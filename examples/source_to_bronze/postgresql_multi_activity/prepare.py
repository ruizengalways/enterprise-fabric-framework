"""A. Freeze the selection and check every enabled capability before dispatch."""
import os
from collections.abc import Sequence

from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.orchestration.bronze import (
    finalize_bronze_group, preflight_blocked_result, preflight_bronze_group,
)
from enterprise_fabric_framework.orchestration.postgresql import postgres_reader
from enterprise_fabric_framework.producer.contracts import BronzeFeatures

from ._cli import selection_cli
from ._runtime import control_plane, mode


def prepare(*, execution_group_id: str | None = None, source_to_bronze_config_ids: Sequence[str] | None = None,
            features: BronzeFeatures) -> dict:
    ids = validate_selection(execution_group_id, source_to_bronze_config_ids)
    if not features.staging_root:
        raise ValueError("Multi-activity execution requires a shared staging_root")
    manager = control_plane()
    if not manager.health_check():
        raise RuntimeError("Control plane unavailable")
    configs = manager.load_configurations(execution_group_id, source_to_bronze_config_ids=ids, features=features)
    readers = postgres_reader(mode(), os.environ)
    group = manager.prepare_execution(
        configurations=configs, execution_group_id=execution_group_id,
        fabric_pipeline_run_id=os.getenv("FABRIC_PIPELINE_RUN_ID"), fabric_operation_id=os.getenv("FABRIC_OPERATION_ID"),
    )

    # Check the reader and writer plus only the enabled schema, quality and reconciliation policies.
    _, failures = preflight_bronze_group(group, resolve_reader=readers.resolve)
    if failures:
        for table in group.executions:
            manager.record_bronze_run_result(preflight_blocked_result(table, failures))
        outcome = finalize_bronze_group(manager, group.pipeline_run_id)
        return dict(pipeline_run_id=group.pipeline_run_id, execution_keys=[], status=outcome.status)

    keys = []
    for table in group.executions:
        flags = table.execution_spec.features
        keys.append(dict(
            pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id=table.source_to_bronze_config_id,
            schema_enabled=flags.schema_enabled, data_quality=flags.data_quality, reconciliation=flags.reconciliation,
        ))
    return dict(pipeline_run_id=group.pipeline_run_id, execution_keys=keys, status="PREPARED")


if __name__ == "__main__":
    selection_cli(prepare)
