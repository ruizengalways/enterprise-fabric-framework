"""Public request and result contracts for Source-to-Bronze producer execution."""

from __future__ import annotations

from collections.abc import Sequence
from enum import StrEnum
import re
from typing import Annotated, Literal, Self

from pydantic import AfterValidator, ConfigDict, Field, JsonValue, model_validator
from pydantic.dataclasses import dataclass

from enterprise_fabric_framework.contracts import (
    CapabilityRef,
    EvidenceRef,
    JsonContract,
    canonical_json,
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


def _bounded_json_object(value: dict[str, JsonValue]) -> dict[str, JsonValue]:
    if len(canonical_json(value).encode("utf-8")) > 16 * 1024:
        raise ValueError("source JSON must be at most 16 KiB")
    return value


SourceOptions = Annotated[dict[str, JsonValue], AfterValidator(_bounded_json_object)]
ReadMode = Literal["FULL", "INCREMENTAL"]
BatchRef = Annotated[str, Field(pattern=r"^batch://[0-9a-f]{64}$")]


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


class _SourceFields(JsonContract):
    source_ref: str = Field(min_length=1, max_length=512, pattern=r"\S")
    read_mode: ReadMode
    reader_options: SourceOptions = Field(default_factory=dict)


class SourceReadConfig(_SourceFields):
    """Source settings passed to a reader without target or policy fields."""

    def matches(self, spec: _SourceFields) -> bool:
        # JSON distinguishes numeric options from booleans even when Python considers them equal.
        return (
            self.source_ref == spec.source_ref
            and self.read_mode == spec.read_mode
            and canonical_json(self.reader_options) == canonical_json(spec.reader_options)
        )


class CursorPosition(JsonContract):
    schema_version: Literal[1] = 1
    schema_ref: CapabilityRef
    payload: SourceOptions


class Checkpoint(JsonContract):
    position: CursorPosition
    row_version: int = Field(gt=0, strict=True)


class ReadPlan(JsonContract):
    schema_version: Literal[1] = 1
    payload: SourceOptions


class PinnedReadPlan(JsonContract):
    batch_ref: BatchRef
    plan: ReadPlan


# Restrict paths before they can enter logs, Spark SQL or the frozen spec.
_STAGING_ROOT = re.compile(
    r"(?:(?:file://|dbfs:)?/|Files/|abfss://[A-Za-z0-9_.-]+@[A-Za-z0-9.-]+/)"
    r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*"
)


@dataclass(frozen=True, kw_only=True, config=ConfigDict(extra="forbid", hide_input_in_errors=True))
class BronzeFeatures:
    """Modules selected for the lifetime of a prepared execution."""

    schema_enabled: bool = True
    data_quality: bool = True
    reconciliation: bool = True
    staging_root: str | None = None

    def __post_init__(self) -> None:
        root = self.staging_root
        if root is not None and (
            len(root) > 1400 or not _STAGING_ROOT.fullmatch(root)
            or any(part in (".", "..") for part in root.split("/"))
        ):
            raise ValueError("staging_root must be a credential-free storage path")


class ProducerExecutionSpec(_SourceFields):
    """Immutable source, target, policy and rule configuration for one table execution."""

    schema_version: Literal[1] = 1
    source_reader: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z][A-Za-z0-9_.-]*$")
    bronze_writer: CapabilityRef
    bronze_target: str = Field(min_length=1, max_length=512, pattern=r"\S")
    features: BronzeFeatures = Field(default_factory=BronzeFeatures)
    schema_policy: FrozenSchemaPolicy | None = None
    quality_rules: tuple[FrozenQualityRule, ...] = ()
    reconciliation_rules: tuple[FrozenReconciliationRule, ...] = ()

    @property
    def source_config(self) -> SourceReadConfig:
        return SourceReadConfig.model_validate(self, from_attributes=True)

    @model_validator(mode="after")
    def validate_execution_spec(self) -> Self:
        if any(rule.failure_action is QualityFailureAction.QUARANTINE for rule in self.quality_rules):
            raise ValueError("Bronze quality rules do not support QUARANTINE")
        return self


class PreparedBronzeExecution(JsonContract):
    """One configuration's execution within a shared pipeline Run."""

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    execution_spec: ProducerExecutionSpec


OrchestratorRunId = Annotated[str, Field(strict=True, max_length=128, pattern=r"\S")]


class OrchestrationContext(JsonContract):
    """External run identifiers supplied by an orchestration entry point."""

    schema_version: Literal[1] = 1
    orchestrator: str = Field(strict=True, max_length=32, pattern=r"\S")
    run_id: OrchestratorRunId | None = None
    step_run_id: OrchestratorRunId | None = None


class PreparedExecutionGroup(JsonContract):
    """Complete bounded context returned by manager-owned execution preparation."""

    schema_version: Literal[1] = 1
    execution_group_id: str | None = Field(default=None, min_length=1, max_length=128)
    pipeline_run_id: str = Field(min_length=1)
    executions: tuple[PreparedBronzeExecution, ...] = Field(min_length=1)
    orchestration_context: OrchestrationContext | None = None

    @model_validator(mode="before")
    @classmethod
    def read_legacy_fabric_ids(cls, value: object) -> object:
        """Read version 1 groups that also serialized top-level Fabric IDs."""
        if not isinstance(value, dict) or (
            "fabric_pipeline_run_id" not in value and "fabric_operation_id" not in value
        ):
            return value
        data = value.copy()
        run_id = data.pop("fabric_pipeline_run_id", None)
        step_run_id = data.pop("fabric_operation_id", None)
        if run_id is not None or step_run_id is not None:
            legacy = OrchestrationContext(orchestrator="fabric", run_id=run_id, step_run_id=step_run_id)
            context = data.get("orchestration_context")
            if context is not None and OrchestrationContext.model_validate(context) != legacy:
                raise ValueError("conflicting Fabric IDs and orchestration context")
            data["orchestration_context"] = legacy
        return data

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
    source_ref: str = Field(min_length=1)
    read_mode: ReadMode
    batch_ref: BatchRef
    selected_rows: int | None = Field(default=None, ge=0)
    evidence_ref: EvidenceRef | None = None


class BronzeManifestResult(JsonContract):
    model_config = ConfigDict(revalidate_instances="always")

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str = Field(min_length=1)
    bronze_target: str = Field(min_length=1)
    completion_state: ManifestCompletionState
    batch_ref: BatchRef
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
    "BatchRef",
    "Checkpoint",
    "CursorPosition",
    "BronzeRunStatus",
    "CommitEvidenceStatus",
    "ExecutionGroupResult",
    "ExecutionGroupStatus",
    "ManifestCompletionState",
    "OrchestrationContext",
    "ProducerExecutionSpec",
    "ProducerRunResult",
    "PreparedBronzeExecution",
    "PreparedExecutionGroup",
    "PinnedReadPlan",
    "ReadPlan",
    "SourceReadConfig",
    "SourceReadEvidence",
]
