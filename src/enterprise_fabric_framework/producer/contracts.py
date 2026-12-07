"""Public request and result contracts for Source-to-Bronze producer execution."""

from __future__ import annotations

from collections.abc import Sequence
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import AliasChoices, AwareDatetime, Field, field_validator, model_validator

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
from enterprise_fabric_framework.utils.temporal import utc_timestamp


type CaptureMode = Literal["FULL", "WATERMARK", "CDC"]


class BuiltinCaptureMethodRef(StrEnum):
    FULL_SNAPSHOT = "full_snapshot"
    TIMESTAMP_WATERMARK = "timestamp_watermark"
    SQL_SERVER_CDC_LSN = "sql_server_cdc_lsn"


LEGACY_CAPTURE_METHOD_REFS = {
    "full@1": BuiltinCaptureMethodRef.FULL_SNAPSHOT,
    "watermark@1": BuiltinCaptureMethodRef.TIMESTAMP_WATERMARK,
    "sql_server_cdc@1": BuiltinCaptureMethodRef.SQL_SERVER_CDC_LSN,
}

DEFAULT_CAPTURE_METHOD_REFS = {
    "FULL": BuiltinCaptureMethodRef.FULL_SNAPSHOT,
    "WATERMARK": BuiltinCaptureMethodRef.TIMESTAMP_WATERMARK,
    "CDC": BuiltinCaptureMethodRef.SQL_SERVER_CDC_LSN,
}


def canonical_capture_method_ref(reference: str) -> str:
    """Resolve a legacy built-in name without changing persisted execution identity."""
    return LEGACY_CAPTURE_METHOD_REFS.get(reference, reference)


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
    source_version: int | None = Field(default=None, ge=0, strict=True)
    source_boundary_ref: EvidenceRef
    lower_bound: JsonScalar = None
    upper_bound: JsonScalar = None

    @model_validator(mode="after")
    def validate_watermark_pair(self) -> Self:
        if (self.lower_bound is None) is not (self.upper_bound is None):
            raise ValueError("source lower_bound and upper_bound must be supplied together")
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
    source_reader: str = Field(
        min_length=1, max_length=128, pattern=r"^[A-Za-z][A-Za-z0-9_.-]*$",
        validation_alias=AliasChoices("source_reader", "source_reader_name"),
    )
    bronze_writer: CapabilityRef = Field(
        validation_alias=AliasChoices("bronze_writer", "bronze_writer_ref"),
    )
    source_ref: str = Field(
        min_length=1, pattern=r"\S", validation_alias=AliasChoices("source_ref", "source_object_ref"),
    )
    bronze_target: str = Field(
        min_length=1, pattern=r"\S",
        validation_alias=AliasChoices("bronze_target", "bronze_relation_ref"),
    )
    read_mode: CaptureMode = Field(validation_alias=AliasChoices("read_mode", "capture_mode"))
    watermark_column: str | None = None
    watermark_initial_value: AwareDatetime | None = None
    watermark_lookback_seconds: int = Field(default=0, ge=0, strict=True)
    boundary: SourceBoundary | None = None
    schema_policy: FrozenSchemaPolicy
    quality_rules: tuple[FrozenQualityRule, ...] = ()
    reconciliation_rules: tuple[FrozenReconciliationRule, ...] = ()

    @model_validator(mode="before")
    @classmethod
    def read_legacy_configuration(cls, value: object) -> object:
        if not isinstance(value, dict) or (
            "capture_method_ref" not in value and "bronze_representation" not in value
            and "lease_resource_keys" not in value
        ):
            return value
        data = dict(value)
        data.pop("bronze_representation", None)
        mode = data.get("read_mode", data.get("capture_mode"))
        legacy_keys = data.pop("lease_resource_keys", ())
        if not isinstance(legacy_keys, (tuple, list)) or (
            legacy_keys and (
                mode not in ("WATERMARK", "CDC") or len(legacy_keys) != 1
                or not isinstance(legacy_keys[0], str) or not legacy_keys[0].startswith("cursor:")
                or not legacy_keys[0].removeprefix("cursor:").strip()
            )
        ):
            raise ValueError("only the configuration checkpoint lease is supported")
        if "capture_method_ref" not in data:
            return data
        reference = data.pop("capture_method_ref")
        if (
            not isinstance(reference, str)
            or not isinstance(mode, str)
            or canonical_capture_method_ref(reference) != DEFAULT_CAPTURE_METHOD_REFS.get(mode)
        ):
            raise ValueError("legacy capture method differs from the default for read_mode")
        return data

    @field_validator("watermark_initial_value", mode="before")
    @classmethod
    def validate_initial_timestamp(cls, value: object) -> object:
        return None if value is None else utc_timestamp(value)

    @model_validator(mode="after")
    def validate_execution_spec(self) -> Self:
        if any(
            rule.failure_action is QualityFailureAction.QUARANTINE for rule in self.quality_rules
        ):
            raise ValueError("Bronze quality rules do not support QUARANTINE")
        if self.read_mode == "WATERMARK":
            if not (self.watermark_column or "").strip():
                raise ValueError("watermark_column is required for WATERMARK capture")
            if self.boundary is None and self.watermark_initial_value is None:
                raise ValueError(
                    "WATERMARK requires watermark_initial_value or an explicit boundary"
                )
            if self.boundary is not None and self.boundary.lower_bound is None:
                raise ValueError("WATERMARK capture requires lower and upper boundaries")
            if (
                self.boundary is not None
                and isinstance(self.boundary.lower_bound, str)
                and isinstance(self.boundary.upper_bound, str)
            ):
                lower = utc_timestamp(self.boundary.lower_bound)
                upper = utc_timestamp(self.boundary.upper_bound)
                if lower > upper:
                    raise ValueError("WATERMARK lower bound exceeds the upper bound")
                object.__setattr__(self, "boundary", self.boundary.model_copy(update={
                    "lower_bound": lower.isoformat(), "upper_bound": upper.isoformat(),
                }))
        elif (
            self.watermark_column is not None
            or self.watermark_initial_value is not None
            or self.watermark_lookback_seconds != 0
        ):
            raise ValueError("watermark parameters are only valid for WATERMARK capture")

        if self.read_mode == "FULL" and self.boundary is not None:
            if self.boundary.lower_bound is not None:
                raise ValueError("FULL capture must not contain watermark boundaries")
        if self.read_mode == "CDC" and self.boundary is not None and (
            self.boundary.lower_bound is None or self.boundary.source_version is None
        ):
            raise ValueError("CDC capture requires pinned bounds and a capture instance identity")

        return self

    @property
    def uses_cursor(self) -> bool:
        return self.read_mode in ("WATERMARK", "CDC")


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
    fabric_pipeline_run_id: str | None = Field(default=None, min_length=1, max_length=128)
    fabric_operation_id: str | None = Field(default=None, min_length=1, max_length=128)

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
    source_ref: str = Field(
        min_length=1, validation_alias=AliasChoices("source_ref", "source_object_ref"),
    )
    capture_mode: CaptureMode
    boundary: SourceBoundary
    selected_rows: int | None = Field(default=None, ge=0)
    evidence_ref: EvidenceRef | None = None


class BronzeManifestResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    bronze_target: str = Field(
        min_length=1, validation_alias=AliasChoices("bronze_target", "bronze_relation_ref"),
    )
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
    status: ExecutionGroupStatus
    run_results: tuple[ProducerRunResult, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_aggregate(self) -> Self:
        if any(result.pipeline_run_id != self.pipeline_run_id for result in self.run_results):
            raise ValueError("group results must belong to the same pipeline run")
        config_ids = [result.source_to_bronze_config_id for result in self.run_results]
        if len(config_ids) != len(set(config_ids)):
            raise ValueError("group results must have unique source configurations")
        expected = execution_group_status(self.run_results)
        if self.status is not expected:
            raise ValueError("execution-group status does not match its run results")
        return self


def execution_group_status(results: Sequence[ProducerRunResult]) -> ExecutionGroupStatus:
    statuses = {result.status for result in results}
    if BronzeRunStatus.FAILED in statuses:
        return ExecutionGroupStatus.PARTIAL_FAILURE
    if BronzeRunStatus.DEFERRED in statuses:
        return ExecutionGroupStatus.DEFERRED
    if BronzeRunStatus.SUCCEEDED_WITH_WARNINGS in statuses:
        return ExecutionGroupStatus.SUCCEEDED_WITH_WARNINGS
    return ExecutionGroupStatus.SUCCEEDED


__all__ = [
    "BronzeManifestResult",
    "BronzeRunError",
    "CaptureMode",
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
    "SourceReadEvidence",
]
