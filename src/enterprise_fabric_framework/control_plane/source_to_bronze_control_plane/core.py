"""Storage-independent Bronze selection and preparation."""

from collections.abc import Mapping, Sequence, Set
from uuid import uuid4

from enterprise_fabric_framework.producer.contracts import (
    OrchestrationContext,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
)


class BronzeRunAlreadyClaimedError(RuntimeError):
    """The table execution can no longer transition from PREPARED to RUNNING."""


class CheckpointVersionConflictError(RuntimeError):
    """The checkpoint changed after the batch's read plan was pinned."""


def validate_identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        raise ValueError(f"{field} must be nonblank and at most 128 characters")
    return value


def validate_selection(
    group_id: str | None,
    config_ids: Sequence[str] | None,
    *, ids_field: str = "source_to_bronze_config_ids",
) -> tuple[str, ...] | None:
    if group_id is not None:
        validate_identifier(group_id, "execution_group_id")
    if config_ids is None:
        if group_id is None:
            raise ValueError(f"provide execution_group_id or {ids_field}")
        return None
    if (
        isinstance(config_ids, (str, bytes))
        or not isinstance(config_ids, Sequence)
        or not config_ids
    ):
        raise ValueError(f"{ids_field} must be a nonempty sequence of IDs")
    ids = tuple(config_ids)
    for config_id in ids:
        validate_identifier(config_id, "configuration ID")
    if len(ids) != len(set(ids)):
        raise ValueError("configuration IDs must be unique")
    return ids


def select_rows(
    rows: Sequence[Mapping[str, object]],
    requested: tuple[str, ...] | None,
) -> dict[str, Mapping[str, object]]:
    selected: dict[str, Mapping[str, object]] = {}
    requested_ids = set(requested) if requested is not None else None
    for row in rows:
        config_id = validate_identifier(
            row["source_to_bronze_config_id"], "projected configuration ID"
        )
        if requested_ids is not None and config_id not in requested_ids:
            continue
        if config_id in selected:
            raise ValueError("control plane returned duplicate source configurations")
        selected[config_id] = row
    if requested is not None:
        missing = set(requested) - selected.keys()
        if missing:
            raise LookupError(
                "requested configurations are missing, disabled, or outside the selected group: "
                + ", ".join(sorted(missing))
            )
        return {config_id: selected[config_id] for config_id in requested}
    if not selected:
        raise LookupError("execution selection has no enabled Bronze configurations")
    return selected


def prepare_group(
    configurations: Mapping[str, ProducerExecutionSpec | Mapping[str, object]],
    execution_group_id: str | None,
    fabric_pipeline_run_id: str | None,
    fabric_operation_id: str | None,
    source_reader_names: Set[str] | None,
    *,
    orchestration_context: OrchestrationContext | None = None,
) -> PreparedExecutionGroup:
    for field, value in (
        ("execution_group_id", execution_group_id),
        ("fabric_pipeline_run_id", fabric_pipeline_run_id),
        ("fabric_operation_id", fabric_operation_id),
    ):
        if value is not None:
            validate_identifier(value, field)
    if fabric_pipeline_run_id is not None or fabric_operation_id is not None:
        if orchestration_context is not None:
            raise ValueError("provide either orchestration_context or legacy Fabric IDs")
        orchestration_context = OrchestrationContext(
            orchestrator="fabric",
            run_id=fabric_pipeline_run_id,
            step_run_id=fabric_operation_id,
        )
    if not isinstance(configurations, Mapping) or not configurations:
        raise ValueError("configurations must be a nonempty mapping")
    validated = {}
    for config_id, configuration in configurations.items():
        validate_identifier(config_id, "configuration ID")
        spec = ProducerExecutionSpec.model_validate(
            configuration.model_dump(mode="python")
            if isinstance(configuration, ProducerExecutionSpec)
            else configuration
        )
        if max(len(spec.source_ref), len(spec.bronze_target)) > 512:
            raise ValueError("source and Bronze references must be at most 512 characters")
        if source_reader_names is not None and spec.source_reader not in source_reader_names:
            raise ValueError(
                f"{config_id}: source reader {spec.source_reader!r} is not registered"
            )
        validated[config_id] = spec

    pipeline_run_id = f"pipeline-{uuid4().hex}"
    fabric_context = (
        orchestration_context
        if orchestration_context is not None and orchestration_context.orchestrator == "fabric"
        else None
    )
    return PreparedExecutionGroup(
        execution_group_id=execution_group_id,
        pipeline_run_id=pipeline_run_id,
        orchestration_context=orchestration_context,
        fabric_pipeline_run_id=fabric_context.run_id if fabric_context else None,
        fabric_operation_id=fabric_context.step_run_id if fabric_context else None,
        executions=tuple(
            PreparedBronzeExecution(
                pipeline_run_id=pipeline_run_id,
                source_to_bronze_config_id=config_id,
                execution_spec=spec,
            )
            for config_id, spec in validated.items()
        ),
    )


def allocation_document(group: PreparedExecutionGroup) -> dict[str, object]:
    context = group.orchestration_context
    return {
        "schema_version": group.schema_version,
        "pipeline_run_id": group.pipeline_run_id,
        "execution_group_id": group.execution_group_id,
        "orchestrator": context.orchestrator if context else None,
        "orchestrator_run_id": context.run_id if context else None,
        "orchestrator_step_run_id": context.step_run_id if context else None,
        # Retain legacy payload keys for existing company SQL profiles.
        "fabric_pipeline_run_id": group.fabric_pipeline_run_id,
        "fabric_operation_id": group.fabric_operation_id,
        "executions": [item.model_dump(mode="json") for item in group.executions],
    }


def validate_allocation(
    group: PreparedExecutionGroup,
    rows: Sequence[Mapping[str, object]],
) -> None:
    expected = {item.source_to_bronze_config_id for item in group.executions}
    allocated = [row["source_to_bronze_config_id"] for row in rows]
    if len(allocated) != len(expected) or set(allocated) != expected:
        raise RuntimeError("control plane did not allocate every prepared configuration")
