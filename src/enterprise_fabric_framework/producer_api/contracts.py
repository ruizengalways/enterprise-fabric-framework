"""Public request and result contracts for Source-to-Bronze producer execution."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, field_validator, model_validator

from enterprise_fabric_framework.contracts import (
    CapabilityRef,
    EvidenceRef,
    JsonContract,
    JsonScalar,
)
from enterprise_fabric_framework.quality import (
    FrozenQualityRule,
    QualityFailureAction,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import ReconciliationResult
from enterprise_fabric_framework.schema import SchemaValidationResult
from enterprise_fabric_framework.reconciliation import FrozenReconciliationRule
from enterprise_fabric_framework.schema import FrozenSchemaPolicy


class SourceCaptureMode(StrEnum):
    FULL = "FULL"
    WATERMARK = "WATERMARK"


class BronzeRepresentation(StrEnum):
    EVENT_LOG = "EVENT_LOG"
    SNAPSHOT = "SNAPSHOT"


class BronzeRunStatus(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    SUCCEEDED_WITH_WARNINGS = "SUCCEEDED_WITH_WARNINGS"
    DEFERRED = "DEFERRED"
    FAILED = "FAILED"


class ExecutionGroupStatus(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    SUCCEEDED_WITH_WARNINGS = "SUCCEEDED_WITH_WARNINGS"
    DEFERRED = "DEFERRED"
    PARTIAL_FAILURE = "PARTIAL_FAILURE"


class ManifestCompletionState(StrEnum):
    PENDING = "PENDING"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"


class CommitEvidenceStatus(StrEnum):
    NOT_REQUESTED = "NOT_REQUESTED"
    AVAILABLE = "AVAILABLE"
    UNAVAILABLE = "UNAVAILABLE"


class SourceBoundary(JsonContract):
    schema_version: Literal[1] = 1
    source_version: int | None = Field(default=None, ge=0)
    source_boundary_ref: EvidenceRef
    lower_bound: JsonScalar = None
    upper_bound: JsonScalar = None

    @model_validator(mode="after")
    def validate_watermark_pair(self) -> Self:
        if (self.lower_bound is None) is not (self.upper_bound is None):
            raise ValueError("watermark lower_bound and upper_bound must be supplied together")
        return self


class SourceCursor(JsonContract):
    """Current bounded cursor state loaded by the manager while its lease is held."""

    schema_version: Literal[1] = 1
    cursor_schema_ref: str | None = None
    cursor_payload: dict[str, JsonScalar] = Field(default_factory=dict)
    row_version: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def validate_cursor_state(self) -> Self:
        if self.row_version == 0 and (self.cursor_schema_ref is not None or self.cursor_payload):
            raise ValueError("an uninitialized cursor must not contain persisted state")
        if self.row_version > 0 and self.cursor_schema_ref is None:
            raise ValueError("a persisted cursor requires cursor_schema_ref")
        return self


class ProducerExecutionSpec(JsonContract):
    """Immutable source, target, policy and rule configuration for one table execution."""

    schema_version: Literal[1] = 1
    source_reader_name: str = Field(
        min_length=1, max_length=128, pattern=r"^[A-Za-z][A-Za-z0-9_.-]*$"
    )
    bronze_writer_ref: CapabilityRef
    source_object_ref: str = Field(min_length=1)
    bronze_relation_ref: str = Field(min_length=1)
    capture_mode: SourceCaptureMode
    capture_method_ref: CapabilityRef
    bronze_representation: BronzeRepresentation
    watermark_column: str | None = None
    watermark_initial_value: AwareDatetime | None = None
    watermark_lookback_seconds: int = Field(default=0, ge=0, strict=True)
    boundary: SourceBoundary | None = None
    schema_policy: FrozenSchemaPolicy
    quality_rules: tuple[FrozenQualityRule, ...] = ()
    reconciliation_rules: tuple[FrozenReconciliationRule, ...] = ()
    lease_resource_keys: tuple[str, ...] = ()

    @field_validator("watermark_initial_value", mode="before")
    @classmethod
    def validate_initial_timestamp(cls, value: object) -> object:
        if value is None or isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            raise ValueError("watermark_initial_value must be an ISO timestamp")
        return datetime.fromisoformat(value)

    @model_validator(mode="after")
    def validate_execution_spec(self) -> Self:
        if any(
            rule.failure_action is QualityFailureAction.QUARANTINE for rule in self.quality_rules
        ):
            raise ValueError("Bronze quality rules do not support QUARANTINE")
        builtin_mode = {
            "full@1": SourceCaptureMode.FULL,
            "watermark@1": SourceCaptureMode.WATERMARK,
        }.get(self.capture_method_ref)
        if builtin_mode is not None and builtin_mode is not self.capture_mode:
            raise ValueError("capture_method_ref is incompatible with capture_mode")
        if self.capture_mode is SourceCaptureMode.WATERMARK:
            if not self.watermark_column:
                raise ValueError("watermark_column is required for WATERMARK capture")
            if self.boundary is None and self.watermark_initial_value is None:
                raise ValueError(
                    "WATERMARK requires watermark_initial_value or an explicit boundary"
                )
            if self.boundary is not None and (
                self.boundary.lower_bound is None or self.boundary.upper_bound is None
            ):
                raise ValueError("WATERMARK capture requires lower and upper boundaries")
        elif (
            self.watermark_column is not None
            or self.watermark_initial_value is not None
            or self.watermark_lookback_seconds != 0
        ):
            raise ValueError("watermark parameters are only valid for WATERMARK capture")

        if self.capture_mode is SourceCaptureMode.FULL and self.boundary is not None:
            if self.boundary.lower_bound is not None:
                raise ValueError("FULL capture must not contain watermark boundaries")

        expected_writer = {
            BronzeRepresentation.EVENT_LOG: "delta_event_log@1",
            BronzeRepresentation.SNAPSHOT: "delta_snapshot@1",
        }[self.bronze_representation]
        if self.bronze_writer_ref in {"delta_event_log@1", "delta_snapshot@1"} and (
            self.bronze_writer_ref != expected_writer
        ):
            raise ValueError("bronze_writer_ref is incompatible with bronze_representation")
        return self


class PreparedBronzeExecution(JsonContract):
    """One configuration's execution within a shared pipeline Run."""

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    execution_spec: ProducerExecutionSpec


class PreparedExecutionGroup(JsonContract):
    """Complete bounded context returned by manager-owned execution preparation."""

    schema_version: Literal[1] = 1
    execution_group_id: str | None = Field(default=None, min_length=1, max_length=128)
    pipeline_run_id: str = Field(min_length=1)
    executions: tuple[PreparedBronzeExecution, ...] = Field(min_length=1)
    config_source: Literal["control_table", "inline"] = "control_table"
    configuration_snapshot_json: str | None = None

    @model_validator(mode="after")
    def validate_lineage(self) -> Self:
        if any(item.pipeline_run_id != self.pipeline_run_id for item in self.executions):
            raise ValueError("all prepared executions must belong to the pipeline run")
        config_ids = [item.source_to_bronze_config_id for item in self.executions]
        if len(config_ids) != len(set(config_ids)):
            raise ValueError(
                "source_to_bronze_config_id values must be unique within the execution group"
            )
        return self


class SourceReadEvidence(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    source_object_ref: str = Field(min_length=1)
    capture_mode: SourceCaptureMode
    boundary: SourceBoundary
    selected_rows: int | None = Field(default=None, ge=0)
    evidence_ref: EvidenceRef | None = None


class BronzeManifestResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    bronze_relation_ref: str = Field(min_length=1)
    completion_state: ManifestCompletionState
    source_boundary_ref: str = Field(min_length=1)
    delta_version: int | None = Field(default=None, ge=0)
    selected_rows: int | None = Field(default=None, ge=0)
    published_rows: int | None = Field(default=None, ge=0)
    rejected_rows: int | None = Field(default=0, ge=0)
    target_commit_ref: EvidenceRef | None = None
    evidence_ref: EvidenceRef | None = None
    commit_evidence_status: CommitEvidenceStatus = CommitEvidenceStatus.NOT_REQUESTED


class BronzeRunError(JsonContract):
    schema_version: Literal[1] = 1
    code: str = Field(min_length=1, max_length=128)
    stage: str = Field(min_length=1, max_length=128)
    retryable: bool = False
    evidence_ref: EvidenceRef | None = None


class ProducerRunResult(JsonContract):
    """Complete bounded producer output, independent of adapter-specific group metadata."""

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    worker_id: str = Field(min_length=1, max_length=80)
    status: BronzeRunStatus
    source_read: SourceReadEvidence | None = None
    schema_validation: SchemaValidationResult | None = None
    quality: QualityRunResult | None = None
    manifest: BronzeManifestResult | None = None
    reconciliation: ReconciliationResult | None = None
    error: BronzeRunError | None = None
    evidence_refs: Annotated[tuple[EvidenceRef, ...], Field(max_length=100)] = ()

    @model_validator(mode="after")
    def validate_outcome(self) -> Self:
        unsuccessful = self.status in {BronzeRunStatus.DEFERRED, BronzeRunStatus.FAILED}
        if unsuccessful and self.error is None:
            raise ValueError("DEFERRED and FAILED Bronze results require a bounded error")
        if not unsuccessful and self.error is not None:
            raise ValueError("successful Bronze results must not contain an error")
        return self


class ExecutionGroupResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    worker_id: str = Field(min_length=1, max_length=80)
    status: ExecutionGroupStatus
    run_results: tuple[ProducerRunResult, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_aggregate(self) -> Self:
        if any(result.worker_id != self.worker_id for result in self.run_results):
            raise ValueError("group results must belong to the same worker attempt")
        if any(result.pipeline_run_id != self.pipeline_run_id for result in self.run_results):
            raise ValueError("group results must belong to the same pipeline run")
        config_ids = [result.source_to_bronze_config_id for result in self.run_results]
        if len(config_ids) != len(set(config_ids)):
            raise ValueError("group results must have unique source configurations")
        expected = (
            ExecutionGroupStatus.PARTIAL_FAILURE
            if any(result.status is BronzeRunStatus.FAILED for result in self.run_results)
            else ExecutionGroupStatus.DEFERRED
            if any(result.status is BronzeRunStatus.DEFERRED for result in self.run_results)
            else ExecutionGroupStatus.SUCCEEDED_WITH_WARNINGS
            if any(
                result.status is BronzeRunStatus.SUCCEEDED_WITH_WARNINGS
                for result in self.run_results
            )
            else ExecutionGroupStatus.SUCCEEDED
        )
        if self.status is not expected:
            raise ValueError("execution-group status does not match its run results")
        return self


__all__ = [
    "BronzeManifestResult",
    "BronzeRepresentation",
    "BronzeRunError",
    "BronzeRunStatus",
    "CommitEvidenceStatus",
    "ExecutionGroupResult",
    "ExecutionGroupStatus",
    "ManifestCompletionState",
    "ProducerExecutionSpec",
    "ProducerRunResult",
    "PreparedBronzeExecution",
    "PreparedExecutionGroup",
    "SourceBoundary",
    "SourceCursor",
    "SourceCaptureMode",
    "SourceReadEvidence",
]
