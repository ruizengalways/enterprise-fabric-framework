"""B2. Validate the frozen schema against the captured Delta version."""
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError, validate_schema
from enterprise_fabric_framework.schema import SparkSchemaValidator

from ._cli import activity_cli
from ._runtime import control_plane, staged_frame


def validate_schema_activity(pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str) -> dict:
    manager = control_plane()
    execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
    if not execution.execution_spec.features.schema_enabled:
        return {"status": "SKIPPED"}

    result = manager.load_schema_result(execution, batch_ref=batch_ref, running=True)
    if result is None:
        frame = staged_frame(manager, execution, batch_ref)
        result = validate_schema(execution, frame, SparkSchemaValidator())
        if result is None:
            raise RuntimeError("Missing schema result")
        manager.record_schema_result(result)
    if not result.passed:
        raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", "VALIDATE_SCHEMA", retryable=False)
    return {"status": result.status}


if __name__ == "__main__":
    activity_cli(validate_schema_activity)
