"""Process-local bindings. No manager, reader or Spark session crosses a task boundary."""
import os

from enterprise_fabric_framework.control_plane import BronzeControlPlaneManager, build_source_to_bronze_control_manager
from enterprise_fabric_framework.orchestration.postgresql import bronze_spark, control_settings
from enterprise_fabric_framework.producer.contracts import PreparedBronzeExecution
from enterprise_fabric_framework.producer.staging import read_staged_batch


def mode() -> str:
    return os.environ.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL")


def control_plane() -> BronzeControlPlaneManager:
    backend, connection, profile = control_settings(os.environ)
    return build_source_to_bronze_control_manager(backend, connection, sql_statements_directory=profile)


def staged_frame(manager: BronzeControlPlaneManager, execution: PreparedBronzeExecution, batch_ref: str):
    path, version = manager.load_staging_evidence(execution, batch_ref=batch_ref)
    return read_staged_batch(
        bronze_spark(mode()), execution, batch_ref=batch_ref, staging_path=path, staging_delta_version=version,
    )
