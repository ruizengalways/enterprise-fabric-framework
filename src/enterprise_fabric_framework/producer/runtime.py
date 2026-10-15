"""Spark data execution for one explicitly bounded Source-to-Bronze operation."""

from __future__ import annotations

import logging
from dataclasses import replace
from collections.abc import Callable
from datetime import datetime

from enterprise_fabric_framework.producer_api import (
    BronzeManifestResult,
    BronzeRunError,
    BronzeRunStatus,
    CommitEvidenceStatus,
    ManifestCompletionState,
    ProducerExecutionSpec,
    PreparedBronzeExecution,
    ProducerRunResult,
    SourceCaptureMode,
    SourceCursor,
    SourceBoundary,
    SourceReadEvidence,
)
from enterprise_fabric_framework.producer.capture import CaptureMethod
from enterprise_fabric_framework.producer.readers import (
    SnapshotReadBoundary,
    SourceReader,
    SourceReadPlan,
    SourceReadRequest,
    WatermarkReadBoundary,
)
from enterprise_fabric_framework.producer.readers import (
    SourceCaptureMode as ReaderCaptureMode,
)
from enterprise_fabric_framework.producer.writers import (
    BronzeWriter,
    BronzeWriteRequest,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import (
    DataQualityEvaluator,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import (
    ReconciliationEvaluator,
    ReconciliationEvidence,
    ReconciliationResult,
)
from enterprise_fabric_framework.schema import SchemaValidationResult, SchemaValidator

LOGGER = logging.getLogger(__name__)


def validate_worker_id(worker_id: object) -> str:
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a nonblank string of at most 80 characters")
    if len(worker_id) > 80:
        raise ValueError("worker_id must be a nonblank string of at most 80 characters")
    return worker_id


class ProducerRuntime:
    """Execute a table with fixed concrete components and return bounded evidence.

    Control state and result persistence are owned by orchestration. Spark DataFrames are
    deliberately kept as local execution objects and are never passed to the control plane.
    """

    def __init__(
        self,
        *,
        execution_spec: ProducerExecutionSpec,
        reader: SourceReader,
        capture_method: CaptureMethod,
        writer: BronzeWriter,
        schema_validator: SchemaValidator,
        quality_evaluator: DataQualityEvaluator,
        reconciliation_evaluator: ReconciliationEvaluator,
        commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None,
    ) -> None:
        if capture_method.capture_mode is not execution_spec.capture_mode:
            raise ProducerRuntimeError("CAPTURE_MODE_MISMATCH", "VALIDATE_CAPABILITIES", retryable=False)
        self._execution_spec = execution_spec
        self._reader = reader
        self._capture_method = capture_method
        self._writer = writer
        self._schema_validator = schema_validator
        self._quality_evaluator = quality_evaluator
        self._reconciliation_evaluator = reconciliation_evaluator
        self._commit_evidence_resolver = commit_evidence_resolver

    def _validate_execution(self, execution: PreparedBronzeExecution) -> None:
        # Boundary pinning belongs to this invocation; all other configuration stays fixed.
        if execution.execution_spec.model_dump(exclude={"boundary"}) != (
            self._execution_spec.model_dump(exclude={"boundary"})
        ):
            raise ProducerRuntimeError(
                "RUNTIME_CONFIGURATION_MISMATCH", "VALIDATE_PREPARED_CONTEXT", retryable=False,
            )

    def prepare_source_boundary(
        self,
        execution: PreparedBronzeExecution,
        *,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        """Compute and source-pin a read selection using explicit control data."""

        self._validate_execution(execution)
        spec = execution.execution_spec
        selection = self._capture_method.build_boundary(spec, cursor, run_started_at)
        if spec.boundary is not None and selection != spec.boundary:
            raise ValueError("capture method changed the prepared source boundary")
        boundary = self._reader.prepare_boundary(
            spec.source_object_ref, selection,
        )
        if (boundary.lower_bound, boundary.upper_bound) != (
            selection.lower_bound, selection.upper_bound,
        ):
            raise ValueError("reader changed the capture selection")
        if selection.source_version is not None and boundary != selection:
            raise ValueError("reader changed an already pinned source boundary")
        ProducerExecutionSpec.model_validate(
            spec.model_copy(update={"boundary": boundary}).model_dump()
        )
        return boundary

    def run(
        self,
        execution: PreparedBronzeExecution,
        *,
        worker_id: str,
        source_boundary: SourceBoundary,
        user_metadata: str | None = None,
        before_publish: Callable[[], None] | None = None,
    ) -> ProducerRunResult:
        """Read, validate, append and reconcile; never access a control manager."""

        worker_id = validate_worker_id(worker_id)
        spec: ProducerExecutionSpec | None = None
        dataframe: object | None = None
        source_read: SourceReadEvidence | None = None
        schema_result: SchemaValidationResult | None = None
        quality_result: QualityRunResult | None = None
        manifest: BronzeManifestResult | None = None
        reconciliation_result: ReconciliationResult | None = None
        boundary: SourceBoundary | None = None
        stage = "VALIDATE_PREPARED_CONTEXT"

        try:
            spec = execution.execution_spec

            self._validate_execution(execution)
            if user_metadata is not None and not isinstance(user_metadata, str):
                raise TypeError("user_metadata must be a string or None")

            stage = "VALIDATE_BOUNDARY"
            if spec.boundary is not None and spec.boundary != source_boundary:
                raise ProducerRuntimeError("SOURCE_BOUNDARY_MISMATCH", stage, retryable=False)
            boundary = source_boundary
            spec = ProducerExecutionSpec.model_validate(
                spec.model_copy(update={"boundary": boundary}).model_dump()
            )
            execution = execution.model_copy(update={"execution_spec": spec})

            stage = "READ_SOURCE"
            read_result = self._reader.read(_source_read_request(spec))
            _validate_read_result(spec, read_result.evidence)
            dataframe = read_result.dataframe
            persist = getattr(dataframe, "persist", None)
            if callable(persist):
                persisted = persist()
                if persisted is not None:
                    dataframe = persisted
            source_read = SourceReadEvidence(
                pipeline_run_id=execution.pipeline_run_id,
                source_to_bronze_config_id=execution.source_to_bronze_config_id,
                source_object_ref=spec.source_object_ref,
                capture_mode=SourceCaptureMode(spec.capture_mode.value),
                boundary=boundary,
                selected_rows=read_result.evidence.source_row_count,
            )

            stage = "VALIDATE_SCHEMA"
            schema_result = self._schema_validator.validate(
                dataframe,
                spec.schema_policy,
                run_id=execution.pipeline_run_id,
            )
            if (
                schema_result.pipeline_run_id != execution.pipeline_run_id
                or schema_result.source_to_bronze_config_id
                not in (None, execution.source_to_bronze_config_id)
            ):
                raise ProducerRuntimeError("SCHEMA_EVIDENCE_IDENTITY_MISMATCH", stage, retryable=False)
            schema_result = schema_result.model_copy(
                update={"source_to_bronze_config_id": execution.source_to_bronze_config_id}
            )
            if schema_result.schema_ref != spec.schema_policy.schema_ref:
                raise ProducerRuntimeError("SCHEMA_EVIDENCE_IDENTITY_MISMATCH", stage, retryable=False)

            if not schema_result.passed:
                raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", "VALIDATE_SCHEMA", retryable=False)

            stage = "EVALUATE_QUALITY"
            quality_evaluation = self._quality_evaluator.evaluate(
                dataframe,
                run_id=execution.pipeline_run_id,
            )
            quality_result = quality_evaluation.result
            if (
                quality_result.pipeline_run_id != execution.pipeline_run_id
                or quality_result.source_to_bronze_config_id
                not in (None, execution.source_to_bronze_config_id)
            ):
                raise ProducerRuntimeError("QUALITY_EVIDENCE_IDENTITY_MISMATCH", stage, retryable=False)
            quality_result = quality_result.model_copy(
                update={"source_to_bronze_config_id": execution.source_to_bronze_config_id}
            )
            quality_evaluation = replace(quality_evaluation, result=quality_result)
            source_read = source_read.model_copy(
                update={
                    "selected_rows": (
                        quality_result.evaluated_rows
                        if quality_result.evaluated_rows is not None
                        else _count_rows(dataframe)
                    )
                }
            )

            if (
                quality_evaluation.quarantine_dataframe is not None
                or (quality_result.quarantined_rows or 0) > 0
            ):
                raise ProducerRuntimeError("BRONZE_QUARANTINE_UNSUPPORTED", stage, retryable=False)
            if quality_result.has_critical_failure:
                raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", stage, retryable=False)

            selected_rows = source_read.selected_rows
            if selected_rows is None:
                selected_rows = _count_rows(dataframe)
            published_rows = (
                quality_result.accepted_rows
                if quality_result.accepted_rows is not None
                else _count_rows(quality_evaluation.valid_dataframe)
            )
            rejected_rows = quality_result.quarantined_rows
            if published_rows > selected_rows:
                raise ProducerRuntimeError("QUALITY_ROW_COUNT_MISMATCH", "EVALUATE_QUALITY", retryable=False)
            if rejected_rows is None:
                rejected_rows = selected_rows - published_rows
            if published_rows + rejected_rows != selected_rows:
                raise ProducerRuntimeError("QUALITY_ROW_COUNT_MISMATCH", "EVALUATE_QUALITY", retryable=False)
            source_read = source_read.model_copy(update={"selected_rows": selected_rows})

            stage = "VALIDATE_FENCING"
            if before_publish is not None:
                before_publish()

            stage = "PUBLISH_BRONZE"
            self._writer.write(
                BronzeWriteRequest(
                    dataframe=quality_evaluation.valid_dataframe,
                    target_table=spec.bronze_relation_ref,
                    user_metadata=user_metadata,
                )
            )

            delta_version = None
            commit_evidence_status = CommitEvidenceStatus.NOT_REQUESTED
            if user_metadata is not None:
                commit_evidence_status = CommitEvidenceStatus.UNAVAILABLE
                if self._commit_evidence_resolver is not None:
                    stage = "RESOLVE_COMMIT_EVIDENCE"
                    try:
                        commit_evidence = self._commit_evidence_resolver.resolve(
                            quality_evaluation.valid_dataframe,
                            spec.bronze_relation_ref,
                            user_metadata,
                        )
                    except Exception:
                        LOGGER.exception(
                            "Bronze append succeeded but commit evidence lookup failed for %s",
                            execution.pipeline_run_id,
                        )
                    else:
                        delta_version = commit_evidence.delta_version
                        commit_evidence_status = CommitEvidenceStatus.AVAILABLE

            manifest = BronzeManifestResult(
                pipeline_run_id=execution.pipeline_run_id,
                source_to_bronze_config_id=execution.source_to_bronze_config_id,
                bronze_relation_ref=spec.bronze_relation_ref,
                completion_state=ManifestCompletionState.COMPLETE,
                source_boundary_ref=boundary.source_boundary_ref,
                delta_version=delta_version,
                selected_rows=selected_rows,
                published_rows=published_rows,
                rejected_rows=rejected_rows,
                target_commit_ref=(
                    f"delta://{spec.bronze_relation_ref}#{delta_version}"
                    if delta_version is not None
                    else None
                ),
                commit_evidence_status=commit_evidence_status,
            )

            stage = "RECONCILE"
            reconciliation_result = self._reconciliation_evaluator.evaluate(
                ReconciliationEvidence(
                    input_rows=selected_rows,
                    output_rows=manifest.published_rows,
                    rejected_rows=manifest.rejected_rows,
                    input_ref=boundary.source_boundary_ref,
                    output_ref=manifest.target_commit_ref,
                ),
                run_id=execution.pipeline_run_id,
            )
            if (
                reconciliation_result.pipeline_run_id != execution.pipeline_run_id
                or reconciliation_result.source_to_bronze_config_id
                not in (None, execution.source_to_bronze_config_id)
            ):
                raise ProducerRuntimeError(
                    "RECONCILIATION_EVIDENCE_IDENTITY_MISMATCH",
                    stage,
                    retryable=False,
                )
            reconciliation_result = reconciliation_result.model_copy(
                update={"source_to_bronze_config_id": execution.source_to_bronze_config_id}
            )

            if reconciliation_result.has_critical_failure:
                raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", stage, retryable=False)

            status = (
                BronzeRunStatus.SUCCEEDED_WITH_WARNINGS
                if quality_result.has_warnings or reconciliation_result.has_warnings
                else BronzeRunStatus.SUCCEEDED
            )
            result = _result(
                execution,
                worker_id,
                spec,
                status,
                source_read,
                schema_result,
                quality_result,
                manifest,
                reconciliation_result,
            )
        except ProducerRuntimeError as error:
            result = _result(
                execution,
                worker_id,
                spec,
                BronzeRunStatus.FAILED,
                source_read,
                schema_result,
                quality_result,
                manifest,
                reconciliation_result,
                error=error.as_contract(),
            )
        except Exception:
            LOGGER.exception(
                "Bronze run %s failed at stage %s",
                execution.pipeline_run_id,
                stage,
            )
            result = _result(
                execution,
                worker_id,
                spec,
                BronzeRunStatus.FAILED,
                source_read,
                schema_result,
                quality_result,
                manifest,
                reconciliation_result,
                error=BronzeRunError(
                    code=f"{stage}_FAILED",
                    stage=stage,
                    retryable=stage
                    in {
                        "RESOLVE_CAPABILITIES",
                        "READ_SOURCE",
                        "VALIDATE_FENCING",
                    },
                ),
            )
        finally:
            _unpersist(dataframe)

        return result


class ProducerRuntimeError(RuntimeError):
    def __init__(self, code: str, stage: str, *, retryable: bool) -> None:
        super().__init__(code)
        self.code = code
        self.stage = stage
        self.retryable = retryable

    def as_contract(self) -> BronzeRunError:
        return BronzeRunError(
            code=self.code,
            stage=self.stage,
            retryable=self.retryable,
        )


def _source_read_request(spec: ProducerExecutionSpec) -> SourceReadRequest:
    if spec.boundary is None:
        raise ValueError("source boundary must be resolved before reading")
    read_plan = SourceReadPlan(
        source_object=spec.source_object_ref,
        capture_mode=ReaderCaptureMode(spec.capture_mode.value),
        watermark_column=spec.watermark_column,
    )
    if spec.capture_mode is SourceCaptureMode.FULL:
        return SourceReadRequest(
            plan=read_plan,
            boundary=SnapshotReadBoundary(source_version=spec.boundary.source_version),
        )
    return SourceReadRequest(
        plan=read_plan,
        boundary=WatermarkReadBoundary(
            lower_bound=spec.boundary.lower_bound,
            upper_bound=spec.boundary.upper_bound,
            source_version=spec.boundary.source_version,
        ),
    )


def _validate_read_result(spec: ProducerExecutionSpec, evidence: object) -> None:
    source_object = getattr(evidence, "source_object", None)
    capture_mode = getattr(evidence, "capture_mode", None)
    boundary = getattr(evidence, "boundary", None)
    expected_request = _source_read_request(spec)
    if (
        source_object != spec.source_object_ref
        or str(capture_mode) != expected_request.plan.capture_mode.value
        or boundary != expected_request.boundary
    ):
        raise ProducerRuntimeError("SOURCE_EVIDENCE_IDENTITY_MISMATCH", "READ_SOURCE", retryable=False)


def _count_rows(dataframe: object) -> int:
    count = getattr(dataframe, "count", None)
    if not callable(count):
        raise TypeError("Spark DataFrame count is required when row-count evidence is missing")
    return int(count())


def _result(
    execution: PreparedBronzeExecution,
    worker_id: str,
    spec: ProducerExecutionSpec | None,
    status: BronzeRunStatus,
    source_read: SourceReadEvidence | None,
    schema_validation: SchemaValidationResult | None,
    quality: QualityRunResult | None,
    manifest: BronzeManifestResult | None,
    reconciliation: ReconciliationResult | None,
    *,
    error: BronzeRunError | None = None,
) -> ProducerRunResult:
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
        worker_id=worker_id,
        status=status,
        source_read=source_read,
        schema_validation=schema_validation,
        quality=quality,
        manifest=manifest,
        reconciliation=reconciliation,
        error=error,
        evidence_refs=evidence_refs,
    )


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


__all__ = ["ProducerRuntime", "ProducerRuntimeError"]
