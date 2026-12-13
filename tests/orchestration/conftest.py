"""Shared launcher bindings for public Bronze workflow tests."""

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from examples.source_to_bronze.postgresql_single_activity import ingest_postgresql_to_bronze as launcher
from enterprise_fabric_framework.control_plane import BronzeControlPlaneManager
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
    load_sql_statements,
)
from enterprise_fabric_framework.producer.contracts import PinnedReadPlan


@pytest.fixture
def postgres_launcher(monkeypatch):
    environment = {
        "CONTROL_PLANE_CONNECTION_STRING": "Server=localhost",
        "SQL_STATEMENTS_DIRECTORY": str(COMMON_SQL_STATEMENTS_DIRECTORY),
        "EXECUTION_GROUP_ID": "daily",
        "LOCAL_POSTGRES_JDBC_PASSWORD": "fixture",
    }
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ=environment))
    monkeypatch.setattr(launcher, "load_environment", Mock())
    manager = Mock(spec=BronzeControlPlaneManager)
    manager.health_check.return_value = True
    manager.fetch_source_checkpoint.return_value = None
    manager.checkpoint_committed.return_value = False
    manager.build_commit_metadata.return_value = "{}"
    manager.pin_read_plan.side_effect = lambda *, plan, **_: PinnedReadPlan(
        batch_ref="batch://" + "a" * 64, plan=plan,
    )
    monkeypatch.setattr(launcher, "build_source_to_bronze_control_manager", Mock(return_value=manager))
    manager._sql = Mock()
    manager._statements = load_sql_statements(COMMON_SQL_STATEMENTS_DIRECTORY)

    spark = Mock()
    builder = Mock()
    for method in (builder.appName, builder.master, builder.config):
        method.return_value = builder
    builder.getOrCreate.return_value = spark
    pyspark = ModuleType("pyspark")
    spark_sql = ModuleType("pyspark.sql")
    spark_sql.SparkSession = SimpleNamespace(builder=builder)
    pyspark.sql = spark_sql
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", spark_sql)
    return manager, manager._sql, spark
