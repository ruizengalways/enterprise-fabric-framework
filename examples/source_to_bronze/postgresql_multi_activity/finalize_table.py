"""B6. Restore the evidence, commit eligible progress and persist one terminal result."""
from enterprise_fabric_framework.control_plane import CheckpointVersionConflictError
from enterprise_fabric_framework.orchestration.bronze import describe_bronze_failure
from enterprise_fabric_framework.producer.contracts import BronzeRunError
from enterprise_fabric_framework.producer.runtime import build_run_result, reconcile

from ._cli import activity_cli
from ._runtime import control_plane


def finalize_table(pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str | None = None,
                   error: BronzeRunError | None = None) -> dict:
    manager = control_plane()
    key = dict(pipeline_run_id=pipeline_run_id, source_to_bronze_config_id=source_to_bronze_config_id)
    execution = manager.load_prepared_execution(**key)
    spec = execution.execution_spec
    flags = spec.features
    schema = quality = manifest = reconciliation = None
    if batch_ref:
        if flags.schema_enabled:
            schema = manager.load_schema_result(execution, batch_ref=batch_ref)
        if flags.data_quality:
            quality = manager.load_quality_result(execution, batch_ref=batch_ref)
        manifest = manager.load_bronze_manifest(execution, batch_ref=batch_ref)
        reconciliation = manager.load_reconciliation_result(execution, batch_ref=batch_ref)

    if error is None:
        if not batch_ref or manifest is None or manifest.completion_state != "COMPLETE":
            raise RuntimeError("Missing completed publication")
        if flags.schema_enabled and (schema is None or not schema.passed):
            raise RuntimeError("Schema has not passed")
        if flags.data_quality and (quality is None or quality.overall_status not in ("PASSED", "WARNING")):
            raise RuntimeError("Quality has not passed")
        if not flags.reconciliation:
            reconciliation = reconcile(execution, manifest, None)
            manager.record_reconciliation_result(reconciliation, batch_ref=batch_ref)
        elif reconciliation is None or reconciliation.status not in ("PASSED", "WARNING") or not reconciliation.passed:
            raise RuntimeError("Reconciliation has not passed")
        if spec.read_mode == "INCREMENTAL":
            try:
                manager.commit_checkpoint(**key, batch_ref=batch_ref)
            except CheckpointVersionConflictError as conflict:
                error = describe_bronze_failure("COMMIT_CHECKPOINT", conflict)
            # Unknown commit outcomes must be inspected before retrying this same key.

    selected = manifest.selected_rows if manifest else quality.evaluated_rows if quality else None
    result = build_run_result(
        execution, captured_batch_ref=batch_ref, selected_rows=selected, schema_validation=schema,
        quality=quality, manifest=manifest, reconciliation=reconciliation, error=error,
    )
    manager.record_bronze_run_result(result)
    return dict(**key, status=result.status)


if __name__ == "__main__":
    activity_cli(finalize_table)
