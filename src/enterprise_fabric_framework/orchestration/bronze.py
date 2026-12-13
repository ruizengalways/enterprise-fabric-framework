"""Coordinate one group of managed Source-to-Bronze batches."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import logging

from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzeTableAlreadyStartedError,
    CheckpointVersionConflictError,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupResult,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
    SourceReadConfig,
    execution_group_status,
)
from enterprise_fabric_framework.producer.readers import ReaderResolutionError, SourceReader
from enterprise_fabric_framework.producer.readers.reader import SourceReaderError
from enterprise_fabric_framework.producer.stage_log import StageLog
from enterprise_fabric_framework.producer.staging import stage_batch
from enterprise_fabric_framework.producer.runtime import (
    ProducerRuntimeError,
    build_run_result,
    cached_dataframe,
    evaluate_quality,
    prepare_publication,
    publish_bronze,
    reconcile,
    validate_schema,
)
from enterprise_fabric_framework.producer.writers import (
    BronzeWriter,
    DefaultBronzeWriterResolver,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import DataQualityEvaluator, DefaultQualityEvaluatorResolver
from enterprise_fabric_framework.reconciliation import (
    DefaultReconciliationEvaluatorResolver, ReconciliationEvaluator,
)
from enterprise_fabric_framework.schema import SchemaValidator, SparkSchemaValidator

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BronzeTableComponents:
    reader: SourceReader
    source_config: SourceReadConfig
    requires_checkpoint: bool
    execution: PreparedBronzeExecution
    writer: BronzeWriter
    schema_validator: SchemaValidator | None
    quality_evaluator: DataQualityEvaluator | None
    reconciliation_evaluator: ReconciliationEvaluator | None
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None

    def validate_execution(self, execution: PreparedBronzeExecution) -> None:
        if self.execution != execution or not self.source_config.matches(execution.execution_spec):
            raise ValueError("components belong to a different execution or configuration")


def bind_bronze_table(
    execution: PreparedBronzeExecution,
    *,
    resolve_reader: Callable[[str], SourceReader],
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
) -> BronzeTableComponents:
    """Validate one frozen spec and bind local components without starting or reading the table."""
    spec = execution.execution_spec
    audit = StageLog(LOGGER, execution.pipeline_run_id, execution.source_to_bronze_config_id)
    audit.start("PREFLIGHT")
    code = "INVALID_SOURCE_PARAMETERS"
    try:
        reader = resolve_reader(spec.source_reader)
        source_config = spec.source_config
        requires_checkpoint = reader.validate_config(
            source_config,
            schema_policy=spec.schema_policy if spec.features.schema_enabled else None,
        )
        if not source_config.matches(spec):
            raise ValueError("reader.validate_config changed the frozen reader options")
        if type(requires_checkpoint) is not bool:
            raise TypeError("reader.validate_config must return a boolean")
        if requires_checkpoint != (spec.read_mode == "INCREMENTAL"):
            raise ValueError("reader checkpoint requirement disagrees with read_mode")
        code = "UNSUPPORTED_CAPABILITY"
        writer = DefaultBronzeWriterResolver().resolve(spec.bronze_writer)
        quality = (
            DefaultQualityEvaluatorResolver().resolve(spec.quality_rules)
            if spec.features.data_quality else None
        )
        reconciliation = (
            DefaultReconciliationEvaluatorResolver().resolve(spec.reconciliation_rules)
            if spec.features.reconciliation else None
        )
        if spec.features.schema_enabled and spec.schema_policy is None:
            raise ProducerRuntimeError("MISSING_SCHEMA_POLICY", "VALIDATE_CAPABILITIES", retryable=False)
        try:
            writer.validate_target(spec.bronze_target)
        except ValueError as error:
            raise ProducerRuntimeError(
                "INVALID_BRONZE_TARGET", "VALIDATE_CAPABILITIES", retryable=False,
            ) from error
        if (spec.features.data_quality and quality is None) or (
            spec.features.reconciliation and reconciliation is None
        ):
            raise ProducerRuntimeError("MISSING_POLICY_EVALUATOR", "VALIDATE_CAPABILITIES", retryable=False)
        components = BronzeTableComponents(
            execution=execution,
            reader=reader,
            source_config=source_config,
            requires_checkpoint=requires_checkpoint,
            writer=writer,
            schema_validator=SparkSchemaValidator() if spec.features.schema_enabled else None,
            quality_evaluator=quality,
            reconciliation_evaluator=reconciliation,
            commit_evidence_resolver=commit_evidence_resolver,
        )
    except Exception as error:
        if isinstance(error, (ProducerRuntimeError, ReaderResolutionError)):
            code = error.code
        elif isinstance(error, NotImplementedError):
            code = "READER_CAPTURE_MODE_UNSUPPORTED"
        audit.fail(error, code)
        raise ProducerRuntimeError(code, "VALIDATE_CAPABILITIES", retryable=False) from None
    audit.done()
    return components


def preflight_bronze_group(
    group: PreparedExecutionGroup,
    *,
    resolve_reader: Callable[[str], SourceReader],
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
) -> tuple[dict[str, BronzeTableComponents], dict[str, BronzeRunError]]:
    """Resolve and validate every table's components before starting any table or reading the source."""
    components: dict[str, BronzeTableComponents] = {}
    failed: dict[str, BronzeRunError] = {}
    for execution in group.executions:
        config_id = execution.source_to_bronze_config_id
        try:
            components[config_id] = bind_bronze_table(
                execution, resolve_reader=resolve_reader, commit_evidence_resolver=commit_evidence_resolver,
            )
        except ProducerRuntimeError as error:
            failed[config_id] = error.as_contract()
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
    group_log = StageLog(LOGGER, group.pipeline_run_id)
    components, failed = preflight_bronze_group(
        group, resolve_reader=resolve_reader, commit_evidence_resolver=commit_evidence_resolver,
    )
    results: list[ProducerRunResult] = []
    for execution in group.executions:
        config_id = execution.source_to_bronze_config_id
        table_log = StageLog(LOGGER, execution.pipeline_run_id, config_id)
        if failed:
            # Failed checks mark their tables FAILED and defer the rest of the group.
            table_log.skip("START_TABLE", "group_preflight_failed")
            result = preflight_blocked_result(execution, failed)
        else:
            result = run_bronze_table(manager, execution, components[config_id])
        if result.source_read:
            table_log.batch_ref = result.source_read.batch_ref
        with table_log.step("RECORD_TABLE_RESULT", outcome=result.status):
            manager.record_bronze_run_result(result)
        results.append(result)
    outcome = ExecutionGroupResult(
        pipeline_run_id=group.pipeline_run_id,
        status=execution_group_status(results),
        run_results=tuple(results),
    )
    with group_log.step("RECORD_GROUP_RESULT", tables=len(results), outcome=outcome.status):
        manager.record_execution_group_result(outcome)
    return outcome


def finalize_bronze_group(
    manager: BronzeControlPlaneManager, pipeline_run_id: str,
) -> ExecutionGroupResult:
    """Finalize a split run from persisted table outcomes without starting any table."""
    log = StageLog(LOGGER, pipeline_run_id)
    with log.step("LOAD_TABLE_RESULTS"):
        results = manager.load_table_results(pipeline_run_id)
    outcome = ExecutionGroupResult(
        pipeline_run_id=pipeline_run_id, status=execution_group_status(results), run_results=results,
    )
    with log.step("RECORD_GROUP_RESULT", tables=len(results), outcome=outcome.status):
        manager.record_execution_group_result(outcome)
    return outcome


class CheckpointOutcomeUnknownError(RuntimeError):
    """Leave the execution open until SQL can confirm the original commit."""


def commit_bronze_checkpoint(
    manager: BronzeControlPlaneManager, *, pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str,
) -> None:
    """On a lost response, confirm the exact batch on a fresh connection without repeating the write."""
    key = dict(pipeline_run_id=pipeline_run_id, source_to_bronze_config_id=source_to_bronze_config_id,
               batch_ref=batch_ref)
    try:
        manager.commit_checkpoint(**key)
    except CheckpointVersionConflictError:
        raise
    except Exception:
        try:
            committed = manager.checkpoint_committed(**key)
        except Exception as error:
            raise CheckpointOutcomeUnknownError(
                f"Cannot confirm checkpoint for {pipeline_run_id}/{source_to_bronze_config_id}/{batch_ref}"
            ) from error
        if not committed:
            raise
        LOGGER.warning("Confirmed checkpoint after commit error run=%s config=%s batch=%s",
                       pipeline_run_id, source_to_bronze_config_id, batch_ref)


def run_bronze_table(
    manager: BronzeControlPlaneManager,
    execution: PreparedBronzeExecution,
    components: BronzeTableComponents,
) -> ProducerRunResult:
    """Run one preflighted table. The caller persists the returned terminal result."""
    components.validate_execution(execution)
    spec = execution.execution_spec
    run_id = execution.pipeline_run_id
    config_id = execution.source_to_bronze_config_id
    identity = {"pipeline_run_id": run_id, "source_to_bronze_config_id": config_id}
    started_at = datetime.now(UTC)
    requires_checkpoint = components.requires_checkpoint
    schema = quality = manifest = reconciliation = diagnostic = None
    captured_batch_ref = selected_rows = None
    log = StageLog(LOGGER, run_id, config_id)
    try:
        log.start("START_TABLE")
        manager.start_table(**identity, requires_checkpoint=requires_checkpoint)
        log.done()
        checkpoint = None
        if requires_checkpoint:
            log.start("FETCH_CHECKPOINT")
            checkpoint = manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id)
            log.done(checkpoint_version=checkpoint.row_version if checkpoint else 0)
        else:
            log.skip("FETCH_CHECKPOINT", "full_snapshot")

        log.start("PLAN_READ")
        config = components.source_config
        plan = components.reader.plan_read(
            config, position=checkpoint.position if checkpoint else None, started_at=started_at,
        )
        components.validate_execution(execution)
        log.done()
        log.start("PIN_READ_PLAN")
        version = checkpoint.row_version if checkpoint else 0
        pinned = manager.pin_read_plan(**identity, plan=plan, expected_row_version=version)
        batch_ref = pinned.batch_ref
        log.batch_ref = batch_ref
        log.done(checkpoint_version=version)

        log.start("READ_SOURCE")
        original_plan = pinned.plan.canonical_hash()
        batch = components.reader.read_batch(config, plan=pinned.plan)
        components.validate_execution(execution)
        if pinned.plan.canonical_hash() != original_plan:
            raise ValueError("reader modified the pinned plan")
        if (batch.next_position is not None) != components.requires_checkpoint:
            raise ValueError("captured batch position does not match reader capabilities")
        log.done(source_rows=batch.source_row_count)
        log.stage = "STAGING"
        frame, staging_path, staging_version = stage_batch(execution, batch_ref, batch.dataframe)
        log.start("RECORD_CAPTURED_BATCH")
        manager.record_captured_batch(
            **identity, batch_ref=batch_ref, next_position=batch.next_position,
            staging_path=staging_path, staging_delta_version=staging_version,
        )
        captured_batch_ref = batch_ref
        selected_rows = batch.source_row_count
        log.done(staging_delta_version=staging_version)

        log.start("PREPARE_BATCH")
        with cached_dataframe(frame) as dataframe:
            log.done()

            # Validate schema and persist the result before acting on a blocking failure.
            if spec.features.schema_enabled:
                log.start("VALIDATE_SCHEMA")
                schema = validate_schema(execution, dataframe, components.schema_validator)
                if schema is None:
                    raise RuntimeError("enabled schema validation returned no result")
                log.checked(schema.status, blocked=not schema.passed)
                log.start("RECORD_SCHEMA_RESULT")
                manager.record_schema_result(schema)
                log.done()
                if not schema.passed:
                    raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", "VALIDATE_SCHEMA", retryable=False)
            else:
                log.skip("VALIDATE_SCHEMA", "enable_schema_false")

            # Evaluate quality, persist diagnostics and determine which frame to publish.
            evaluation = None
            if spec.features.data_quality:
                log.start("EVALUATE_QUALITY")
                evaluation = evaluate_quality(execution, dataframe, components.quality_evaluator)
                if evaluation is None:
                    raise RuntimeError("enabled data quality returned no result")
                quality = evaluation.result
                log.checked(
                    quality.overall_status, blocked=quality.has_critical_failure, evaluated_rows=quality.evaluated_rows,
                )
                if quality.evaluated_rows is not None:
                    selected_rows = quality.evaluated_rows
                log.start("RECORD_QUALITY_RESULT")
                manager.record_quality_result(quality)
                log.done()
                if quality.has_critical_failure:
                    raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", "EVALUATE_QUALITY", retryable=False)
                log.start("PREPARE_PUBLICATION")
            else:
                log.skip("EVALUATE_QUALITY", "enable_dq_false")
                log.start("COUNT_SOURCE_ROWS" if selected_rows is None else "PREPARE_PUBLICATION")
            publication = prepare_publication(
                dataframe, source_row_count=batch.source_row_count, quality=evaluation,
            )
            selected_rows = publication.selected_rows
            log.done(selected_rows=selected_rows)

            # Append to Bronze and save publication evidence before reconciliation.
            log.start("PUBLISH_BRONZE")
            manifest = publish_bronze(
                execution, publication, batch_ref=batch_ref, writer=components.writer,
                commit_evidence_resolver=components.commit_evidence_resolver,
                user_metadata=manager.build_commit_metadata(execution, batch_ref=batch_ref),
            )
            log.done(
                published_rows=manifest.published_rows, rejected_rows=manifest.rejected_rows,
                delta_version=manifest.delta_version, commit_evidence=manifest.commit_evidence_status,
            )
            log.start("RECORD_MANIFEST")
            manager.record_bronze_manifest_result(execution, manifest)
            log.done()

        # Reconcile using the manifest counts and batch reference.
        if spec.features.reconciliation:
            log.start("RECONCILE")
        else:
            log.skip("RECONCILE", "enable_reconciliation_false")
        reconciliation = reconcile(execution, manifest, components.reconciliation_evaluator)
        if spec.features.reconciliation:
            log.checked(reconciliation.status, blocked=not reconciliation.passed)
        log.start("RECORD_RECONCILIATION_RESULT")
        manager.record_reconciliation_result(reconciliation, batch_ref=batch_ref)
        log.done(outcome=reconciliation.status)
        if not reconciliation.passed:
            raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", "RECONCILE", retryable=False)

        if requires_checkpoint:
            log.start("COMMIT_CHECKPOINT")
            commit_bronze_checkpoint(manager, **identity, batch_ref=batch_ref)
            log.done(checkpoint_committed="true")
        else:
            log.skip("COMMIT_CHECKPOINT", "full_snapshot")
    except CheckpointOutcomeUnknownError as error:
        log.fail(error, "CHECKPOINT_OUTCOME_UNKNOWN")
        raise
    except BronzeTableAlreadyStartedError as error:
        log.fail(error, "ALREADY_STARTED")
        raise
    except Exception as error:
        diagnostic = describe_bronze_failure(log.stage, error)
        if log.stage != "STAGING":  # staging already logged the attempted path
            log.fail(error, diagnostic.code, stage=diagnostic.stage)

    return build_run_result(
        execution, captured_batch_ref=captured_batch_ref, selected_rows=selected_rows,
        schema_validation=schema, quality=quality,
        manifest=manifest, reconciliation=reconciliation, error=diagnostic,
    )


def describe_bronze_failure(stage: str, error: Exception) -> BronzeRunError:
    """Classify a stage failure using bounded diagnostics."""
    if isinstance(error, ProducerRuntimeError):
        diagnostic = error.as_contract()
    elif isinstance(error, CheckpointVersionConflictError):
        diagnostic = BronzeRunError(code="CHECKPOINT_VERSION_CONFLICT", stage=stage)
    elif isinstance(error, SourceReaderError):
        diagnostic = BronzeRunError(code=error.code, stage=stage, retryable=error.retryable)
    else:
        diagnostic = BronzeRunError(code=f"{stage}_FAILED", stage=stage, retryable=stage == "PREPARE_BATCH")
    return diagnostic
