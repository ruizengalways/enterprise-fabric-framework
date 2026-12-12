"""Small test bindings for the public Bronze paths. Frames stand in for Spark, never business rows."""

from hashlib import sha256
from unittest.mock import Mock

from enterprise_fabric_framework.control_plane import BronzeControlPlaneManager, LocalDevSqlBronzeControlPlaneManager
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures, PinnedReadPlan, PreparedBronzeExecution, PreparedExecutionGroup, ProducerExecutionSpec,
)

NO_CHECKS = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)


def execution(config_id="orders", *, incremental=False, **overrides):
    spec = dict(
        source_reader="crm_jdbc", source_ref=f"dbo.{config_id}", bronze_target=f"bronze.{config_id}",
        bronze_writer="delta_event_log@1", features=NO_CHECKS,
        read_mode="INCREMENTAL" if incremental else "FULL",
        reader_options={"cursor_policy": "TIMESTAMP", "cursor_column": "modified_at",
                        "initial_value": "2020-01-01T00:00:00Z"} if incremental else {},
    )
    return PreparedBronzeExecution(
        pipeline_run_id="pipeline-42", source_to_bronze_config_id=config_id,
        execution_spec=ProducerExecutionSpec.model_validate(spec | overrides),
    )


def group(*tables):
    return PreparedExecutionGroup(pipeline_run_id="pipeline-42", executions=tables)


def manager_for(prepared):
    manager = Mock(spec=BronzeControlPlaneManager)
    manager.health_check.return_value = True
    manager.load_configurations.return_value = {
        item.source_to_bronze_config_id: item.execution_spec for item in prepared.executions
    }
    manager.prepare_execution.return_value = prepared
    manager.fetch_source_checkpoint.return_value = None

    def pin(*, plan, pipeline_run_id, source_to_bronze_config_id, **_):
        digest = sha256(f"{pipeline_run_id}/{source_to_bronze_config_id}".encode()).hexdigest()
        return PinnedReadPlan(batch_ref=f"batch://{digest}", plan=plan)

    manager.pin_read_plan.side_effect = pin
    manager.build_commit_metadata.return_value = "fixture-marker"
    return manager


def sql_manager():
    return LocalDevSqlBronzeControlPlaneManager(
        "Server=localhost", sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
    )


def spark_frame(count=3):
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = count
    return frame
