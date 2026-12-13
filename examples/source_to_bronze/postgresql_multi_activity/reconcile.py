"""B5. Reconcile the persisted publication counts without reading Spark data."""
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError, reconcile
from enterprise_fabric_framework.reconciliation import DefaultReconciliationEvaluatorResolver

from ._cli import activity_cli
from ._runtime import control_plane


def reconcile_activity(pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str) -> dict:
    manager = control_plane()
    execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
    spec = execution.execution_spec
    if not spec.features.reconciliation:
        return {"status": "SKIPPED"}
    manifest = manager.load_bronze_manifest(execution, batch_ref=batch_ref, running=True)
    if manifest is None:
        raise RuntimeError("Missing publication manifest")
    evaluator = DefaultReconciliationEvaluatorResolver().resolve(spec.reconciliation_rules)
    result = reconcile(execution, manifest, evaluator)
    manager.record_reconciliation_result(result, batch_ref=batch_ref)
    if not result.passed:
        raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", "RECONCILE", retryable=False)
    return {"status": result.status}


if __name__ == "__main__":
    activity_cli(reconcile_activity)
