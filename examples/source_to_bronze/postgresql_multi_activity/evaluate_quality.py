"""B3. Verify schema eligibility, evaluate DQ and persist evidence before blocking."""
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError, evaluate_quality
from enterprise_fabric_framework.quality import DefaultQualityEvaluatorResolver

from ._cli import activity_cli
from ._runtime import control_plane, staged_frame


def evaluate_quality_activity(pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str) -> dict:
    manager = control_plane()
    execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
    spec = execution.execution_spec
    if not spec.features.data_quality:
        return {"status": "SKIPPED"}
    if spec.features.schema_enabled:
        schema = manager.load_schema_result(execution, batch_ref=batch_ref, running=True)
        if schema is None or not schema.passed:
            raise RuntimeError("Schema has not passed")

    result = manager.load_quality_result(execution, batch_ref=batch_ref, running=True)
    if result is None:
        frame = staged_frame(manager, execution, batch_ref)
        evaluator = DefaultQualityEvaluatorResolver().resolve(spec.quality_rules)
        evaluation = evaluate_quality(execution, frame, evaluator)
        if evaluation is None:
            raise RuntimeError("Missing quality result")
        result = evaluation.result
        manager.record_quality_result(result)
    if result.has_critical_failure:
        raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", "EVALUATE_QUALITY", retryable=False)
    return {"status": result.overall_status}


if __name__ == "__main__":
    activity_cli(evaluate_quality_activity)
