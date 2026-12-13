"""Spark data execution for one explicitly bounded Source-to-Bronze operation."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
import logging

from enterprise_fabric_framework.producer.contracts import (
    BronzeManifestResult,
    BronzeRunError,
    BronzeRunStatus,
    CommitEvidenceStatus,
    ManifestCompletionState,
    PreparedBronzeExecution,
    ProducerRunResult,
    BatchRef,
    SourceReadEvidence,
)
from enterprise_fabric_framework.producer.readers.reader import DataFrame
from enterprise_fabric_framework.producer.writers import (
    BronzeWriter,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import (
    DataQualityEvaluator,
    QualityEvaluation,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import (
    ReconciliationEvaluator,
    ReconciliationResult,
    ReconciliationStatus,
)
from enterprise_fabric_framework.schema import SchemaValidationResult, SchemaValidator

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PublicationInput:
    dataframe: DataFrame
    selected_rows: int
    published_rows: int
    rejected_rows: int


def validate_schema(
    execution: PreparedBronzeExecution, dataframe: DataFrame, validator: SchemaValidator | None,
) -> SchemaValidationResult | None:
    """Return the schema result so callers can persist it before handling a failure."""
    spec = execution.execution_spec
    if not spec.features.schema_enabled:
        return None
    if validator is None or spec.schema_policy is None:
        raise ProducerRuntimeError("MISSING_SCHEMA_POLICY", "VALIDATE_SCHEMA", retryable=False)
    result = validator.validate(dataframe, spec.schema_policy, run_id=execution.pipeline_run_id)
    if (
        result.pipeline_run_id != execution.pipeline_run_id
        or result.source_to_bronze_config_id not in (None, execution.source_to_bronze_config_id)
        or result.schema_ref != spec.schema_policy.schema_ref
    ):
        raise ProducerRuntimeError("SCHEMA_EVIDENCE_IDENTITY_MISMATCH", "VALIDATE_SCHEMA", retryable=False)
    return result.model_copy(update={"source_to_bronze_config_id": execution.source_to_bronze_config_id})


def evaluate_quality(
    execution: PreparedBronzeExecution, dataframe: DataFrame, evaluator: DataQualityEvaluator | None,
) -> QualityEvaluation | None:
    """Return the Spark frame and evidence from the configured quality checks."""
    if not execution.execution_spec.features.data_quality:
        return None
    if evaluator is None:
        raise ProducerRuntimeError("MISSING_POLICY_EVALUATOR", "EVALUATE_QUALITY", retryable=False)
    evaluation = evaluator.evaluate(dataframe, run_id=execution.pipeline_run_id)
    result = evaluation.result
    if (
        result.pipeline_run_id != execution.pipeline_run_id
        or result.source_to_bronze_config_id not in (None, execution.source_to_bronze_config_id)
    ):
        raise ProducerRuntimeError("QUALITY_EVIDENCE_IDENTITY_MISMATCH", "EVALUATE_QUALITY", retryable=False)
    evaluated_rows = result.evaluated_rows
    if evaluated_rows is None:
        evaluated_rows = _count_rows(dataframe)
    result = result.model_copy(update={
        "source_to_bronze_config_id": execution.source_to_bronze_config_id,
        "evaluated_rows": evaluated_rows,
    })
    result.validate_rules(execution.execution_spec.quality_rules)
    return replace(evaluation, result=result)


def prepare_publication(
    dataframe: DataFrame, *, source_row_count: int | None, quality: QualityEvaluation | None,
) -> PublicationInput:
    """Apply the quality gate and determine the frame and counts to publish."""
    if quality is None:
        count = source_row_count if source_row_count is not None else _count_rows(dataframe)
        return PublicationInput(dataframe, count, count, 0)

    result = quality.result
    stage = "EVALUATE_QUALITY"
    if quality.quarantine_dataframe is not None or (result.quarantined_rows or 0) > 0:
        raise ProducerRuntimeError("BRONZE_QUARANTINE_UNSUPPORTED", stage, retryable=False)
    if result.has_critical_failure:
        raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", stage, retryable=False)

    selected = result.evaluated_rows
    if selected is None:
        selected = _count_rows(dataframe)
    published = result.accepted_rows
    if published is None:
        published = _count_rows(quality.valid_dataframe)
    rejected = result.quarantined_rows if result.quarantined_rows is not None else selected - published
    if published > selected or published + rejected != selected:
        raise ProducerRuntimeError("QUALITY_ROW_COUNT_MISMATCH", stage, retryable=False)
    return PublicationInput(quality.valid_dataframe, selected, published, rejected)


def publish_bronze(
    execution: PreparedBronzeExecution, publication: PublicationInput, *,
    writer: BronzeWriter, commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
    batch_ref: BatchRef, user_metadata: str | None = None,
) -> BronzeManifestResult:
    """Append a checked Spark batch and return its publication manifest."""
    if user_metadata is not None and not isinstance(user_metadata, str):
        raise TypeError("user_metadata must be a string or None")
    target = execution.execution_spec.bronze_target
    writer.write(publication.dataframe, target_table=target, user_metadata=user_metadata)

    delta_version = None
    evidence_status = CommitEvidenceStatus.NOT_REQUESTED
    if user_metadata is not None:
        evidence_status = CommitEvidenceStatus.UNAVAILABLE
        if commit_evidence_resolver is not None:
            try:
                version = commit_evidence_resolver.resolve(publication.dataframe, target, user_metadata)
                if type(version) is not int or not 0 <= version < 2**63:
                    raise ValueError("Delta commit version must be a nonnegative SQL bigint")
            except Exception as error:
                LOGGER.warning(
                    "Bronze append completed, with commit evidence unavailable for %s (%s)",
                    execution.pipeline_run_id, type(error).__name__,
                )
            else:
                delta_version = version
                evidence_status = CommitEvidenceStatus.AVAILABLE

    return BronzeManifestResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        bronze_target=target,
        completion_state=ManifestCompletionState.COMPLETE,
        batch_ref=batch_ref,
        delta_version=delta_version,
        selected_rows=publication.selected_rows,
        published_rows=publication.published_rows,
        rejected_rows=publication.rejected_rows,
        target_commit_ref=f"delta://{target}#{delta_version}" if delta_version is not None else None,
        commit_evidence_status=evidence_status,
    )


def reconcile(
    execution: PreparedBronzeExecution, manifest: BronzeManifestResult,
    evaluator: ReconciliationEvaluator | None,
) -> ReconciliationResult:
    """Compare counts from the completed manifest and return the reconciliation evidence."""
    run_id = execution.pipeline_run_id
    config_id = execution.source_to_bronze_config_id
    if (
        manifest.pipeline_run_id != run_id
        or manifest.source_to_bronze_config_id != config_id
        or manifest.bronze_target != execution.execution_spec.bronze_target
        or manifest.completion_state is not ManifestCompletionState.COMPLETE
    ):
        raise ProducerRuntimeError("MANIFEST_IDENTITY_MISMATCH", "RECONCILE", retryable=False)
    if not execution.execution_spec.features.reconciliation:
        return ReconciliationResult(
            pipeline_run_id=run_id, source_to_bronze_config_id=config_id,
            status=ReconciliationStatus.SKIPPED, rule_results=(),
        )
    if evaluator is None:
        raise ProducerRuntimeError("MISSING_POLICY_EVALUATOR", "RECONCILE", retryable=False)
    manifest = BronzeManifestResult.model_validate(manifest)
    result = evaluator.evaluate(
        run_id=run_id,
        input_rows=manifest.selected_rows,
        output_rows=manifest.published_rows,
        rejected_rows=manifest.rejected_rows,
    )
    result = ReconciliationResult.model_validate(result)
    if result.status is ReconciliationStatus.SKIPPED:
        raise ProducerRuntimeError("UNEXPECTED_RECONCILIATION_SKIP", "RECONCILE", retryable=False)
    if result.pipeline_run_id != run_id or result.source_to_bronze_config_id not in (None, config_id):
        raise ProducerRuntimeError("RECONCILIATION_EVIDENCE_IDENTITY_MISMATCH", "RECONCILE", retryable=False)
    result.validate_rules(execution.execution_spec.reconciliation_rules)
    return result.model_copy(update={"source_to_bronze_config_id": config_id})


class ProducerRuntimeError(RuntimeError):
    def __init__(
        self, code: str, stage: str, *, retryable: bool, detail: str | None = None,
    ) -> None:
        super().__init__(f"{code}: {detail}" if detail is not None else code)
        self.code = code
        self.stage = stage
        self.retryable = retryable

    def as_contract(self) -> BronzeRunError:
        return BronzeRunError(
            code=self.code,
            stage=self.stage,
            retryable=self.retryable,
        )


def _count_rows(dataframe: object) -> int:
    count = getattr(dataframe, "count", None)
    if not callable(count):
        raise TypeError("Spark DataFrame count is required when row-count evidence is missing")
    return int(count())


def build_run_result(
    execution: PreparedBronzeExecution,
    *,
    captured_batch_ref: BatchRef | None = None,
    selected_rows: int | None = None,
    schema_validation: SchemaValidationResult | None = None,
    quality: QualityRunResult | None = None,
    manifest: BronzeManifestResult | None = None,
    reconciliation: ReconciliationResult | None = None,
    error: BronzeRunError | None = None,
) -> ProducerRunResult:
    source_read = None
    if captured_batch_ref is not None:
        spec = execution.execution_spec
        source_read = SourceReadEvidence(
            pipeline_run_id=execution.pipeline_run_id,
            source_to_bronze_config_id=execution.source_to_bronze_config_id,
            source_ref=spec.source_ref, read_mode=spec.read_mode, batch_ref=captured_batch_ref,
            selected_rows=selected_rows,
        )
    if error is not None:
        status = BronzeRunStatus.FAILED
    elif (quality is not None and quality.has_warnings) or (
        reconciliation is not None and reconciliation.has_warnings
    ):
        status = BronzeRunStatus.SUCCEEDED_WITH_WARNINGS
    else:
        status = BronzeRunStatus.SUCCEEDED
    evidence_refs = tuple(
        value
        for value in (
            source_read.evidence_ref if source_read is not None else None,
            manifest.evidence_ref if manifest is not None else None,
            reconciliation.evidence_ref if reconciliation is not None else None,
        )
        if value is not None
    )
    return ProducerRunResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        status=status,
        source_read=source_read,
        schema_validation=schema_validation,
        quality=quality,
        manifest=manifest,
        reconciliation=reconciliation,
        error=error,
        evidence_refs=evidence_refs,
    )


@contextmanager
def cached_dataframe(dataframe: DataFrame) -> Iterator[DataFrame]:
    """Keep one Spark frame available to the single-session stages."""
    try:
        persist = getattr(dataframe, "persist", None)
        if callable(persist):
            persisted = persist()
            if persisted is not None:
                dataframe = persisted
        yield dataframe
    finally:
        _unpersist(dataframe)


def _unpersist(dataframe: object | None) -> None:
    if dataframe is None:
        return
    unpersist = getattr(dataframe, "unpersist", None)
    if callable(unpersist):
        try:
            try:
                unpersist(blocking=False)
            except TypeError:
                unpersist()
        except Exception as error:
            LOGGER.warning("Could not unpersist the source DataFrame error_type=%s", type(error).__name__)


__all__ = [
    "validate_schema", "evaluate_quality", "prepare_publication", "publish_bronze", "reconcile",
    "ProducerRuntimeError", "PublicationInput", "build_run_result",
    "cached_dataframe",
]
