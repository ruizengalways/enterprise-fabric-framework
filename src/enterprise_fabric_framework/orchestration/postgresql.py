"""Shared deployment bindings for the PostgreSQL Bronze examples."""
from collections.abc import Mapping

from enterprise_fabric_framework.producer.contracts import BronzeFeatures
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver

POSTGRES_READER = "local_postgres_jdbc"


def control_settings(env: Mapping[str, str]) -> tuple[str, str, str]:
    """Require an explicit SQL connection and a complete deployment profile."""
    connection = env.get("CONTROL_PLANE_CONNECTION_STRING", "")
    profile = env.get("SQL_STATEMENTS_DIRECTORY", "")
    if not connection.strip():
        raise ValueError("CONTROL_PLANE_CONNECTION_STRING must be set")
    if not profile.strip():
        raise ValueError("SQL_STATEMENTS_DIRECTORY must be set")
    return env.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL"), connection, profile


def bronze_features(
    env: Mapping[str, str], *, enable_schema: bool | str | None = None,
    enable_dq: bool | str | None = None, enable_reconciliation: bool | str | None = None,
    enable_staging: bool | str | None = None, staging_root: str | None = None,
) -> BronzeFeatures:
    """Explicit pipeline values take precedence over environment settings."""
    def flag(value: bool | str | None, name: str, default: bool = True) -> bool:
        if value is None:
            value = env.get(name, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise ValueError(f"{name} must be a boolean (true or false)")

    root = None
    if flag(enable_staging, "ENABLE_STAGING", False):
        root = staging_root if staging_root is not None else env.get("STAGING_ROOT")
        if not isinstance(root, str) or not root.strip():
            raise ValueError("staging_root is required when staging is enabled")
        root = root.rstrip("/")
    return BronzeFeatures(
        schema_enabled=flag(enable_schema, "ENABLE_SCHEMA"),
        data_quality=flag(enable_dq, "ENABLE_DATA_QUALITY"),
        reconciliation=flag(enable_reconciliation, "ENABLE_RECONCILIATION"),
        staging_root=root,
    )


def bronze_spark(control_plane_mode: str):
    from pyspark.sql import SparkSession

    spark_builder = SparkSession.builder.appName("PostgreSQL to Bronze").config(
        "spark.sql.session.timeZone", "UTC",
    )
    if control_plane_mode != "FABRIC":
        spark_builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        spark_builder.config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    return spark_builder.getOrCreate()


def postgres_reader(control_plane_mode: str, env: Mapping[str, str]) -> SourceReaderResolver:
    postgres_jdbc_url = env.get(
        "LOCAL_POSTGRES_JDBC_URL", "jdbc:postgresql://127.0.0.1:5432/source_fixture",
    )
    postgres_jdbc_username = env.get("LOCAL_POSTGRES_JDBC_USERNAME", "source_test")
    postgres_jdbc_password = env.get("LOCAL_POSTGRES_JDBC_PASSWORD", "")

    spark = bronze_spark(control_plane_mode)
    return SourceReaderResolver({
        POSTGRES_READER: lambda: JdbcReader(
            spark,
            url=postgres_jdbc_url,
            username=postgres_jdbc_username,
            password=postgres_jdbc_password,
            options={"driver": "org.postgresql.Driver"},
        ),
    })
