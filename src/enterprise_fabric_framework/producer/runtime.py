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
    ProducerExecutionSpec,
    PreparedBronzeExecution,
    ProducerRunResult,
    BatchRef,
    SourceReadEvidence,
)
from enterprise_fabric_framework.producer.readers import CapturedBatch
from enterprise_fabric_framework.producer.readers.reader import DataFrame, SourceReaderError
from enterprise_fabric_framework.producer.writers import (
    BronzeWriter,
    BronzeWriteRequest,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import (
    DataQualityEvaluator,
    NotNullDataQualityEvaluator,
    QualityEvaluation,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import (
    CompositeReconciliationEvaluator,
    ReconciliationEvaluator,
    ReconciliationEvidence,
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


class ProducerRuntime:
    """Execute a table with fixed concrete components and return bounded evidence.

    Control state and result persistence are owned by orchestration. Spark DataFrames are
    deliberately kept as local execution objects and are never passed to the control plane.
    """

    def __init__(
        self,
        *,
        execution_spec: ProducerExecutionSpec,
        writer: BronzeWriter,
        schema_validator: SchemaValidator | None,
        quality_evaluator: DataQualityEvaluator | None,
        reconciliation_evaluator: ReconciliationEvaluator | None,
        commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
    ) -> None:
        if execution_spec.features.schema_enabled and (
            execution_spec.schema_policy is None or schema_validator is None
        ):
            raise ProducerRuntimeError("MISSING_SCHEMA_POLICY", "VALIDATE_CAPABILITIES", retryable=False)
        try:
            writer.validate_target(execution_spec.bronze_target)
        except ValueError as error:
            raise ProducerRuntimeError(
                "INVALID_BRONZE_TARGET", "VALIDATE_CAPABILITIES", retryable=False,
                detail=str(error),
            ) from error
        features = execution_spec.features
        if (features.data_quality and execution_spec.quality_rules and quality_evaluator is None) or (
            features.reconciliation and execution_spec.reconciliation_rules and reconciliation_evaluator is None
        ):
            raise ProducerRuntimeError("MISSING_POLICY_EVALUATOR", "VALIDATE_CAPABILITIES", retryable=False)
        self._execution_spec = execution_spec
        self.ingestion_method = writer
        self.schema_method = schema_validator
        self.quality_method = quality_evaluator
        self.reconciliation_method = reconciliation_evaluator
        self.commit_evidence_method = commit_evidence_resolver
        self._quality_evaluator = quality_evaluator if features.data_quality else None
        if features.data_quality and self._quality_evaluator is None:
            self._quality_evaluator = NotNullDataQualityEvaluator(())
        self._reconciliation_evaluator = reconciliation_evaluator if features.reconciliation else None
        if features.reconciliation and self._reconciliation_evaluator is None:
            self._reconciliation_evaluator = CompositeReconciliationEvaluator(())

    def validate_execution(self, execution: PreparedBronzeExecution) -> None:
        """Check that the runtime was built for this configuration."""
        if execution.execution_spec != self._execution_spec:
            raise ProducerRuntimeError(
                "RUNTIME_CONFIGURATION_MISMATCH", "VALIDATE_PREPARED_CONTEXT", retryable=False,
            )

    def validate_schema(
        self, execution: PreparedBronzeExecution, dataframe: DataFrame,
    ) -> SchemaValidationResult | None:
        """Return the schema result so callers can persist it before handling a failure."""
        self.validate_execution(execution)
        spec = execution.execution_spec
        if not spec.features.schema_enabled:
            return None
        assert self.schema_method is not None and spec.schema_policy is not None
        result = self.schema_method.validate(dataframe, spec.schema_policy, run_id=execution.pipeline_run_id)
        if (
            result.pipeline_run_id != execution.pipeline_run_id
            or result.source_to_bronze_config_id not in (None, execution.source_to_bronze_config_id)
            or result.schema_ref != spec.schema_policy.schema_ref
        ):
            raise ProducerRuntimeError("SCHEMA_EVIDENCE_IDENTITY_MISMATCH", "VALIDATE_SCHEMA", retryable=False)
        return result.model_copy(update={"source_to_bronze_config_id": execution.source_to_bronze_config_id})

    def evaluate_quality(
        self, execution: PreparedBronzeExecution, dataframe: DataFrame,
    ) -> QualityEvaluation | None:
        """Return the Spark frame and evidence from the configured quality checks."""
        self.validate_execution(execution)
        if self._quality_evaluator is None:
            return None
        evaluation = self._quality_evaluator.evaluate(dataframe, run_id=execution.pipeline_run_id)
        result = evaluation.result
        if (
            result.pipeline_run_id != execution.pipeline_run_id
            or result.source_to_bronze_config_id not in (None, execution.source_to_bronze_config_id)
        ):
            raise ProducerRuntimeError("QUALITY_EVIDENCE_IDENTITY_MISMATCH", "EVALUATE_QUALITY", retryable=False)
        evaluated_rows = result.evaluated_rows
        if evaluated_rows is None:
            evaluated_rows = _count_rows(dataframe)
        return replace(evaluation, result=result.model_copy(update={
            "source_to_bronze_config_id": execution.source_to_bronze_config_id,
            "evaluated_rows": evaluated_rows,
        }))

    def prepare_publication(
        self, dataframe: DataFrame, *, source_row_count: int | None, quality: QualityEvaluation | None,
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

    def publish(
        self, execution: PreparedBronzeExecution, publication: PublicationInput, *,
        batch_ref: BatchRef, user_metadata: str | None = None,
    ) -> BronzeManifestResult:
        """Append a checked Spark batch and return its publication manifest."""
        self.validate_execution(execution)
        if user_metadata is not None and not isinstance(user_metadata, str):
            raise TypeError("user_metadata must be a string or None")
        target = execution.execution_spec.bronze_target
        self.ingestion_method.write(
            BronzeWriteRequest(dataframe=publication.dataframe, target_table=target, user_metadata=user_metadata),
        )

        delta_version = None
        evidence_status = CommitEvidenceStatus.NOT_REQUESTED
        if user_metadata is not None:
            evidence_status = CommitEvidenceStatus.UNAVAILABLE
            if self.commit_evidence_method is not None:
                try:
                    evidence = self.commit_evidence_method.resolve(publication.dataframe, target, user_metadata)
                except Exception as error:
                    LOGGER.warning(
                        "Bronze append completed, with commit evidence unavailable for %s (%s)",
                        execution.pipeline_run_id, type(error).__name__,
                    )
                else:
                    delta_version = evidence.delta_version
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
        self, execution: PreparedBronzeExecution, manifest: BronzeManifestResult,
    ) -> ReconciliationResult:
        """Compare counts from the completed manifest and return the reconciliation evidence."""
        self.validate_execution(execution)
        run_id = execution.pipeline_run_id
        config_id = execution.source_to_bronze_config_id
        if (
            manifest.pipeline_run_id != run_id
            or manifest.source_to_bronze_config_id != config_id
            or manifest.bronze_target != execution.execution_spec.bronze_target
            or manifest.completion_state is not ManifestCompletionState.COMPLETE
        ):
            raise ProducerRuntimeError("MANIFEST_IDENTITY_MISMATCH", "RECONCILE", retryable=False)
        if self._reconciliation_evaluator is None:
            return ReconciliationResult(
                pipeline_run_id=run_id, source_to_bronze_config_id=config_id,
                status=ReconciliationStatus.SKIPPED, passed=True, rule_results=(),
            )
        result = self._reconciliation_evaluator.evaluate(
            ReconciliationEvidence(
                input_rows=manifest.selected_rows,
                output_rows=manifest.published_rows,
                rejected_rows=manifest.rejected_rows,
                input_ref=manifest.batch_ref,
                output_ref=manifest.target_commit_ref,
            ),
            run_id=run_id,
        )
        if result.pipeline_run_id != run_id or result.source_to_bronze_config_id not in (None, config_id):
            raise ProducerRuntimeError("RECONCILIATION_EVIDENCE_IDENTITY_MISMATCH", "RECONCILE", retryable=False)
        return result.model_copy(update={"source_to_bronze_config_id": config_id})

    def run(
        self,
        execution: PreparedBronzeExecution,
        *,
        batch: CapturedBatch,
        batch_ref: BatchRef,
        user_metadata: str | None = None,
    ) -> ProducerRunResult:
        """Run the Spark stages together and return the evidence collected so far."""
        source_read = schema = quality = manifest = reconciliation = None
        diagnostic = None
        stage = "VALIDATE_PREPARED_CONTEXT"
        try:
            self.validate_execution(execution)
            if user_metadata is not None and not isinstance(user_metadata, str):
                raise TypeError("user_metadata must be a string or None")
            stage = "PREPARE_BATCH"
            with cached_dataframe(batch.dataframe) as dataframe:
                source_read = source_read_evidence(execution, batch_ref, batch.source_row_count)
                stage = "VALIDATE_SCHEMA"
                schema = self.validate_schema(execution, dataframe)
                if schema is not None and not schema.passed:
                    raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", stage, retryable=False)

                stage = "EVALUATE_QUALITY"
                evaluation = self.evaluate_quality(execution, dataframe)
                if evaluation is not None:
                    quality = evaluation.result
                    if quality.evaluated_rows is not None:
                        source_read = source_read.model_copy(update={"selected_rows": quality.evaluated_rows})
                else:
                    stage = "COUNT_SOURCE_ROWS"
                publication = self.prepare_publication(
                    dataframe, source_row_count=batch.source_row_count, quality=evaluation,
                )
                source_read = source_read.model_copy(update={"selected_rows": publication.selected_rows})

                stage = "PUBLISH_BRONZE"
                manifest = self.publish(execution, publication, batch_ref=batch_ref, user_metadata=user_metadata)
                stage = "RECONCILE"
                reconciliation = self.reconcile(execution, manifest)
                if not reconciliation.passed:
                    raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", stage, retryable=False)
        except ProducerRuntimeError as error:
            diagnostic = error.as_contract()
        except SourceReaderError as error:
            diagnostic = BronzeRunError(code=error.code, stage=stage, retryable=error.retryable)
        except Exception as error:
            LOGGER.error(
                "run=%s config=%s batch=%s stage=%s error_type=%s",
                execution.pipeline_run_id, execution.source_to_bronze_config_id,
                batch_ref, stage, type(error).__name__,
            )
            diagnostic = BronzeRunError(code=f"{stage}_FAILED", stage=stage, retryable=stage == "PREPARE_BATCH")

        return build_run_result(
            execution, source_read=source_read, schema_validation=schema, quality=quality,
            manifest=manifest, reconciliation=reconciliation, error=diagnostic,
        )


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


def source_read_evidence(
    execution: PreparedBronzeExecution, batch_ref: BatchRef, source_row_count: int | None,
) -> SourceReadEvidence:
    spec = execution.execution_spec
    return SourceReadEvidence(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        source_ref=spec.source_ref, read_mode=spec.read_mode, batch_ref=batch_ref,
        selected_rows=source_row_count,
    )


def build_run_result(
    execution: PreparedBronzeExecution,
    *,
    source_read: SourceReadEvidence | None = None,
    schema_validation: SchemaValidationResult | None = None,
    quality: QualityRunResult | None = None,
    manifest: BronzeManifestResult | None = None,
    reconciliation: ReconciliationResult | None = None,
    error: BronzeRunError | None = None,
) -> ProducerRunResult:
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
        except Exception:
            LOGGER.exception("Could not unpersist the source DataFrame")


__all__ = [
    "ProducerRuntime", "ProducerRuntimeError", "PublicationInput", "build_run_result",
    "cached_dataframe", "source_read_evidence",
]
