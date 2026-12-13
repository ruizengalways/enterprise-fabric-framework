"""Silver preparation contracts and deferred processing evidence."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, model_validator

from enterprise_fabric_framework.contracts import JsonContract


class BronzeToSilverConfig(JsonContract):
    """One independent Silver consumer with optional framework upstream dependencies."""

    schema_version: Literal[1] = 1
    bronze_to_silver_config_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    bronze_relation_ref: str = Field(min_length=1)
    silver_relation_ref: str = Field(min_length=1)
    checkpoint_ref: str = Field(min_length=1)
    load_strategy: Literal["APPEND", "SCD1", "SCD2", "REPLACE"] = "APPEND"
    dependency_config_ids: tuple[str, ...] = ()

    @model_validator(mode="after")
    def reject_shared_target_and_checkpoint(self) -> BronzeToSilverConfig:
        if self.bronze_relation_ref == self.silver_relation_ref:
            raise ValueError("Silver target must differ from the retained Bronze relation")
        if any(not value.strip() for value in self.dependency_config_ids):
            raise ValueError("dependency configuration IDs must not be blank")
        if len(set(self.dependency_config_ids)) != len(self.dependency_config_ids):
            raise ValueError("duplicate dependency configuration IDs")
        return self


class PreparedSilverExecution(JsonContract):
    """One consumer selected for execution, or blocked by explicit upstream dependencies."""

    schema_version: Literal[1] = 1
    config: BronzeToSilverConfig
    status: Literal["READY", "SKIPPED"]
    blocked_dependency_ids: tuple[str, ...] = ()


class PreparedSilverExecutionGroup(JsonContract):
    """Fresh Silver preparation; readiness does not imply data has been processed."""

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    execution_group_id: str | None = Field(default=None, min_length=1)
    upstream_bronze_run_id: str | None = Field(default=None, min_length=1)
    ignore_dependencies: bool = False
    executions: tuple[PreparedSilverExecution, ...]


class FrozenSilverPlan(JsonContract):
    """Deferred typed Silver plan retained so scaffold modules remain importable."""

    schema_version: Literal[1] = 1
    config: BronzeToSilverConfig
    load_strategy: str = Field(min_length=1)


class SilverBatchEvidence(JsonContract):
    schema_version: Literal[1] = 1
    silver_run_id: str = Field(min_length=1)
    query_identity: str = Field(min_length=1)
    batch_id: int = Field(ge=0)
    completion_state: str = Field(min_length=1)
    input_rows: int | None = Field(default=None, ge=0)
    accepted_rows: int | None = Field(default=None, ge=0)
    target_commit_ref: str | None = None


class SilverRunRequest(JsonContract):
    schema_version: Literal[1] = 1
    silver_run_id: str = Field(min_length=1)
    worker_id: str = Field(min_length=1)


__all__ = [
    "BronzeToSilverConfig",
    "PreparedSilverExecution",
    "PreparedSilverExecutionGroup",
    "FrozenSilverPlan",
    "SilverBatchEvidence",
    "SilverRunRequest",
]
