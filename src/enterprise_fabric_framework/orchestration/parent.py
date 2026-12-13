"""Operator parameters and routing shared by Notebook and Spark job launchers."""

from collections.abc import Callable
from typing import Literal, Self

from pydantic import model_validator

from enterprise_fabric_framework.consumer.delivery import PreparedSilverExecutionGroup
from enterprise_fabric_framework.contracts import JsonContract, canonical_json
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import (
    validate_identifier,
    validate_selection,
)
from enterprise_fabric_framework.producer.contracts import ExecutionGroupResult, ExecutionGroupStatus


class PipelineRequest(JsonContract):
    run_mode: Literal["all", "bronze_only", "silver_only"]
    execution_group_id: str | None = None
    bronze_config_ids: tuple[str, ...] | None = None
    silver_config_ids: tuple[str, ...] | None = None
    upstream_bronze_run_id: str | None = None

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        if self.run_mode != "silver_only":
            validate_selection(self.execution_group_id, self.bronze_config_ids, ids_field="bronze_config_ids")
            if self.upstream_bronze_run_id is not None:
                raise ValueError("upstream_bronze_run_id is only valid for silver_only")
        elif self.bronze_config_ids is not None:
            raise ValueError("bronze_config_ids requires a Bronze run")
        if self.run_mode != "bronze_only":
            validate_selection(self.execution_group_id, self.silver_config_ids, ids_field="silver_config_ids")
        elif self.silver_config_ids is not None:
            raise ValueError("silver_config_ids requires a Silver preparation")
        if self.upstream_bronze_run_id is not None:
            validate_identifier(self.upstream_bronze_run_id, "upstream_bronze_run_id")
        return self


class PipelineResult(JsonContract):
    schema_version: Literal[1] = 1
    bronze: ExecutionGroupResult | None = None
    silver_preparation: PreparedSilverExecutionGroup | None = None

    def summary_json(self) -> str:
        """Project Bronze routing keys and outcomes for operators, keeping Silver preparation intact."""
        document = self.model_dump(mode="json", include={"silver_preparation"})
        group = self.bronze
        document["bronze"] = None
        if group is not None:
            tables = []
            for result in group.run_results:
                table = result.model_dump(mode="json", include={"source_to_bronze_config_id", "status"})
                if result.error is not None:
                    table["error"] = result.error.model_dump(mode="json", include={"stage", "code", "retryable"})
                tables.append(table)
            document["bronze"] = {
                "pipeline_run_id": group.pipeline_run_id, "status": group.status, "tables": tables,
            }
        return canonical_json(document)


def run_parent(
    request: PipelineRequest,
    *,
    run_bronze: Callable[..., ExecutionGroupResult],
    prepare_silver: Callable[..., PreparedSilverExecutionGroup],
) -> PipelineResult:
    """Wait for Bronze finalization and use that exact run for Silver dependency checks."""
    bronze = None
    silver = None
    upstream = request.upstream_bronze_run_id
    if request.run_mode in ("all", "bronze_only"):
        bronze = run_bronze(
            execution_group_id=request.execution_group_id,
            source_to_bronze_config_ids=request.bronze_config_ids,
        )
        if bronze.status is ExecutionGroupStatus.DEFERRED:
            # Silver dependencies can only reference a completed Bronze run.
            return PipelineResult(bronze=bronze)
        upstream = bronze.pipeline_run_id
    if request.run_mode in ("all", "silver_only"):
        silver = prepare_silver(
            execution_group_id=request.execution_group_id,
            bronze_to_silver_config_ids=request.silver_config_ids,
            upstream_bronze_run_id=upstream,
        )
    return PipelineResult(bronze=bronze, silver_preparation=silver)
