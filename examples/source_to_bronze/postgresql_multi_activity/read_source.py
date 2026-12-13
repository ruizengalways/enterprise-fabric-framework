"""B1. Start once, pin a plan and materialize the captured batch before recording its candidate."""
import os
from datetime import UTC, datetime

from enterprise_fabric_framework.control_plane import BronzeTableAlreadyStartedError
from enterprise_fabric_framework.orchestration.bronze import bind_bronze_table
from enterprise_fabric_framework.orchestration.postgresql import postgres_reader
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError
from enterprise_fabric_framework.producer.staging import stage_batch

from ._cli import activity_cli
from ._runtime import control_plane, mode


def read_source(pipeline_run_id: str, source_to_bronze_config_id: str) -> dict:
    key = dict(pipeline_run_id=pipeline_run_id, source_to_bronze_config_id=source_to_bronze_config_id)
    # A failed launcher must never replace a peer that already claimed this execution.
    try:
        manager = control_plane()
        execution = manager.load_prepared_execution(**key)
        if not execution.execution_spec.features.staging_root:
            raise ProducerRuntimeError("STAGING_REQUIRED", "VALIDATE_CAPABILITIES", retryable=False)
        readers = postgres_reader(mode(), os.environ)
        components = bind_bronze_table(execution, resolve_reader=readers.resolve)
        reader, source = components.reader, components.source_config
        incremental = components.requires_checkpoint
        started_at = datetime.now(UTC)
        manager.start_table(**key, requires_checkpoint=incremental)
    except (BronzeTableAlreadyStartedError, ProducerRuntimeError):
        raise
    except Exception as exc:
        raise ProducerRuntimeError("START_TABLE_FAILED", "START_TABLE", retryable=False) from exc

    checkpoint = None
    if incremental:
        checkpoint = manager.fetch_source_checkpoint(source_to_bronze_config_id=source_to_bronze_config_id)

    plan = reader.plan_read(source, position=checkpoint.position if checkpoint else None, started_at=started_at)
    components.validate_execution(execution)
    pinned = manager.pin_read_plan(**key, plan=plan, expected_row_version=checkpoint.row_version if checkpoint else 0)
    original = pinned.plan.canonical_hash()
    batch = reader.read_batch(source, plan=pinned.plan)
    components.validate_execution(execution)
    if original != pinned.plan.canonical_hash() or (batch.next_position is not None) != incremental:
        raise ValueError("Capture differs from the pinned plan or checkpoint mode")

    _, path, version = stage_batch(execution, pinned.batch_ref, batch.dataframe)
    manager.record_captured_batch(
        **key, batch_ref=pinned.batch_ref, next_position=batch.next_position,
        staging_path=path, staging_delta_version=version,
    )
    return dict(**key, batch_ref=pinned.batch_ref, staging_path=path, staging_delta_version=version)


if __name__ == "__main__":
    activity_cli(read_source)
