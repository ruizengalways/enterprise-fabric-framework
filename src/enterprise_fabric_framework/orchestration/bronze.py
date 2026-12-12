"""Coordinate one group of managed Source-to-Bronze batches."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import logging

from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzeRunAlreadyClaimedError,
    CheckpointVersionConflictError,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupResult,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
    execution_group_status,
)
from enterprise_fabric_framework.producer.readers import ReaderResolutionError, SourceReader
from enterprise_fabric_framework.producer.readers.reader import SourceReaderError
from enterprise_fabric_framework.producer.runtime import ProducerRuntime, ProducerRuntimeError
from enterprise_fabric_framework.producer.writers import (
    DefaultBronzeWriterResolver,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import DefaultQualityEvaluatorResolver
from enterprise_fabric_framework.reconciliation import DefaultReconciliationEvaluatorResolver
from enterprise_fabric_framework.schema import SparkSchemaValidator

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BronzeTableComponents:
    reader: SourceReader
    requires_checkpoint: bool
    runtime: ProducerRuntime


def preflight_bronze_group(
    group: PreparedExecutionGroup,
    *,
    resolve_reader: Callable[[str], SourceReader],
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
) -> tuple[dict[str, BronzeTableComponents], dict[str, BronzeRunError]]:
    """Resolve and validate every table's components before any claim or source I/O."""
    components: dict[str, BronzeTableComponents] = {}
    failed: dict[str, BronzeRunError] = {}
    for execution in group.executions:
        config_id = execution.source_to_bronze_config_id
        spec = execution.execution_spec
        code = "INVALID_SOURCE_PARAMETERS"
        try:
            reader = resolve_reader(spec.source_reader)
            capabilities = reader.validate_config(
                spec.source_config,
                schema_policy=spec.schema_policy if spec.features.schema_enabled else None,
            )
            code = "UNSUPPORTED_CAPABILITY"
            writer = DefaultBronzeWriterResolver().resolve(spec.bronze_writer)
            quality = (
                DefaultQualityEvaluatorResolver().resolve(spec.quality_rules)
                if spec.features.data_quality and spec.quality_rules else None
            )
            reconciliation = (
                DefaultReconciliationEvaluatorResolver().resolve(spec.reconciliation_rules)
                if spec.features.reconciliation else None
            )
            runtime = ProducerRuntime(
                execution_spec=spec,
                writer=writer,
                schema_validator=SparkSchemaValidator() if spec.features.schema_enabled else None,
                quality_evaluator=quality,
                reconciliation_evaluator=reconciliation,
                commit_evidence_resolver=commit_evidence_resolver,
            )
            components[config_id] = BronzeTableComponents(reader, capabilities.requires_checkpoint, runtime)
        except Exception as error:
            if isinstance(error, ProducerRuntimeError):
                code = error.code
            elif isinstance(error, ReaderResolutionError):
                code = error.code
            elif isinstance(error, NotImplementedError):
                code = "READER_CAPTURE_MODE_UNSUPPORTED"
            LOGGER.error("config=%s stage=PREFLIGHT code=%s error_type=%s", config_id, code, type(error).__name__)
            failed[config_id] = BronzeRunError(code=code, stage="VALIDATE_CAPABILITIES")

    return components, failed


def preflight_blocked_result(
    execution: PreparedBronzeExecution, failures: Mapping[str, BronzeRunError],
) -> ProducerRunResult:
    error = failures.get(execution.source_to_bronze_config_id)
    return ProducerRunResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        status=BronzeRunStatus.FAILED if error else BronzeRunStatus.DEFERRED,
        error=error or BronzeRunError(code="GROUP_PREFLIGHT_FAILED", stage="VALIDATE_CAPABILITIES"),
    )


def run_bronze_group(
    manager: BronzeControlPlaneManager,
    group: PreparedExecutionGroup,
    *,
    resolve_reader: Callable[[str], SourceReader],
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
) -> ExecutionGroupResult:
    """Preflight all tables, then execute them serially."""
    components, failed = preflight_bronze_group(
        group, resolve_reader=resolve_reader, commit_evidence_resolver=commit_evidence_resolver,
    )
    results: list[ProducerRunResult] = []
    for execution in group.executions:
        config_id = execution.source_to_bronze_config_id
        if failed:
            result = preflight_blocked_result(execution, failed)
        else:
            result = _run_table(manager, execution, components[config_id])
        manager.record_bronze_run_result(result)
        results.append(result)
    outcome = ExecutionGroupResult(
        pipeline_run_id=group.pipeline_run_id,
        status=execution_group_status(results),
        run_results=tuple(results),
    )
    manager.record_execution_group_result(outcome)
    return outcome


def _run_table(
    manager: BronzeControlPlaneManager,
    execution: PreparedBronzeExecution,
    components: BronzeTableComponents,
) -> ProducerRunResult:
    spec = execution.execution_spec
    run_id = execution.pipeline_run_id
    config_id = execution.source_to_bronze_config_id
    identity = {"pipeline_run_id": run_id, "source_to_bronze_config_id": config_id}
    started_at = datetime.now(UTC)
    stage = "CLAIM"
    result: ProducerRunResult | None = None
    batch_ref: str | None = None
    try:
        manager.mark_bronze_run_running(**identity, requires_checkpoint=components.requires_checkpoint)
        stage = "FETCH_CHECKPOINT"
        checkpoint = (
            manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id)
            if components.requires_checkpoint else None
        )
        stage = "PLAN_READ"
        config = spec.source_config
        plan = components.reader.plan_read(
            config, position=checkpoint.position if checkpoint else None, started_at=started_at,
        )
        stage = "PIN_READ_PLAN"
        version = checkpoint.row_version if checkpoint else 0
        pinned = manager.pin_read_plan(**identity, plan=plan, expected_row_version=version)
        batch_ref = pinned.batch_ref
        LOGGER.info("run=%s config=%s batch=%s checkpoint_version=%s", run_id, config_id, batch_ref, version)

        stage = "READ_SOURCE"
        original_plan = pinned.plan.canonical_hash()
        batch = components.reader.read_batch(config, plan=pinned.plan)
        if pinned.plan.canonical_hash() != original_plan:
            raise ValueError("reader modified the pinned plan")
        stage = "RECORD_CAPTURED_BATCH"
        if (batch.next_position is not None) != components.requires_checkpoint:
            raise ValueError("captured batch position does not match reader capabilities")
        manager.record_captured_batch(**identity, batch_ref=batch_ref, next_position=batch.next_position)

        stage = "PROCESS_BATCH"
        result = components.runtime.run(
            execution, batch=batch, batch_ref=batch_ref,
            user_metadata=manager.build_commit_metadata(execution, batch_ref=batch_ref),
        )
        stage = "RECORD_BATCH_RESULT"
        if result.manifest is not None:
            manager.record_bronze_manifest_result(execution, result.manifest)
        if result.schema_validation is not None:
            manager.record_schema_result(result.schema_validation)
        if result.quality is not None:
            manager.record_quality_result(result.quality)
        if result.reconciliation is not None:
            manager.record_reconciliation_result(result.reconciliation, batch_ref=batch_ref)

        if components.requires_checkpoint and result.error is None:
            stage = "COMMIT_CHECKPOINT"
            manager.commit_checkpoint(**identity, batch_ref=batch_ref)
            LOGGER.info("run=%s config=%s batch=%s checkpoint_committed=true", run_id, config_id, batch_ref)
    except BronzeRunAlreadyClaimedError:
        raise
    except Exception as error:
        diagnostic = describe_bronze_failure(execution, batch_ref=batch_ref, stage=stage, error=error)
        if result is None:
            return ProducerRunResult(
                pipeline_run_id=run_id, source_to_bronze_config_id=config_id,
                status=BronzeRunStatus.FAILED, error=diagnostic,
            )
        return result.model_copy(update={"status": BronzeRunStatus.FAILED, "error": diagnostic})

    LOGGER.info("run=%s config=%s batch=%s status=%s", run_id, config_id, batch_ref, result.status)
    return result


def describe_bronze_failure(
    execution: PreparedBronzeExecution, *, batch_ref: str | None, stage: str, error: Exception,
) -> BronzeRunError:
    """Classify and log a stage failure using bounded diagnostics."""
    if isinstance(error, ProducerRuntimeError):
        diagnostic = error.as_contract()
    elif isinstance(error, CheckpointVersionConflictError):
        diagnostic = BronzeRunError(code="CHECKPOINT_VERSION_CONFLICT", stage=stage)
    elif isinstance(error, SourceReaderError):
        diagnostic = BronzeRunError(code=error.code, stage=stage, retryable=error.retryable)
    else:
        diagnostic = BronzeRunError(code=f"{stage}_FAILED", stage=stage, retryable=stage == "PREPARE_BATCH")
    LOGGER.error(
        "run=%s config=%s batch=%s stage=%s code=%s error_type=%s",
        execution.pipeline_run_id, execution.source_to_bronze_config_id,
        batch_ref, diagnostic.stage, diagnostic.code, type(error).__name__,
    )
    return diagnostic
