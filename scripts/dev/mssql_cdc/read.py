"""Show native CDC and timestamp-based changes from the local MSSQL fixture."""

import os
from argparse import ArgumentParser
from datetime import UTC, datetime

from pyspark.sql import SparkSession, functions as F

from enterprise_fabric_framework.producer.capture import CaptureRequest
from enterprise_fabric_framework.producer.capture.sql_server_cdc import SqlServerCdcCapture
from enterprise_fabric_framework.producer.contracts import SourceCursor
from enterprise_fabric_framework.producer.readers import JdbcReader, SqlServerCdcReader
from enterprise_fabric_framework.utils.temporal import utc_timestamp


def show_native_changes(spark: SparkSession, options: dict[str, str]) -> None:
    reader = SqlServerCdcReader(
        spark,
        url=options["url"],
        username=options["user"],
        password=options["password"],
    )
    capture_instance = "dbo_customer"
    selection = SqlServerCdcCapture().build_boundary(
        CaptureRequest(
            source_ref=capture_instance,
            source_reader_name="sql_server_cdc",
            capture_mode="CDC",
        ),
        SourceCursor(),
        datetime.now(UTC),
    )
    bounds = reader.prepare_boundary(capture_instance, selection)
    assert bounds.source_version is not None
    rows = reader.read(
        "CDC", table_name=capture_instance, lower_bound=bounds.lower_bound,
        upper_bound=bounds.upper_bound, version=bounds.source_version,
    ).dataframe
    order = ("__$start_lsn", "__$seqval", "__$operation", "customer_id")
    latest = rows.orderBy(*(F.desc(column) for column in order)).limit(20)
    print(
        f"Native CDC for dbo.customer through {bounds.upper_bound} (latest 20 row images)",
        flush=True,
    )
    latest.orderBy(*order).select(
        F.hex("__$start_lsn").alias("commit_lsn"),
        F.hex("__$seqval").alias("sequence_lsn"),
        F.element_at(
            F.array(*(F.lit(op) for op in ("DELETE", "INSERT", "UPDATE_BEFORE", "UPDATE_AFTER"))),
            F.col("__$operation"),
        ).alias("change_type"),
        "customer_id",
        "status",
        "created_at",
        "updated_at",
    ).show(
        truncate=False,
    )


def show_watermark_changes(
    spark: SparkSession,
    options: dict[str, str],
    since: datetime,
    until: datetime,
) -> None:
    reader = JdbcReader(
        spark,
        url=options["url"],
        username=options["user"],
        password=options["password"],
        options={"driver": options["driver"]},
    )
    rows = reader.read(
        "WATERMARK", table_name="dbo.customer_soft_delete", watermark_column="updated_at",
        lower_bound=since, upper_bound=until,
    ).dataframe
    changes = rows.withColumn(
        "inferred_change",
        F.when(F.col("is_deleted"), F.lit("DELETE"))
        .when(F.col("created_at") == F.col("updated_at"), F.lit("INSERT"))
        .otherwise(F.lit("UPDATE")),
    )
    print(f"JDBC watermark for dbo.customer_soft_delete [{since.isoformat()}, {until.isoformat()})")
    latest = changes.orderBy(F.desc("updated_at"), F.desc("customer_id")).limit(20)
    latest.orderBy("updated_at", "customer_id").show(truncate=False)


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "--since",
        type=utc_timestamp,
        default="2000-01-01T00:00:00Z",
        help="inclusive JDBC watermark in ISO 8601 with a timezone",
    )
    parser.add_argument(
        "--until",
        type=utc_timestamp,
        help="exclusive JDBC watermark, defaults to the current UTC time",
    )
    args = parser.parse_args()
    until = args.until or datetime.now(UTC)
    if args.since >= until:
        parser.error("--since must be earlier than --until")

    options = {
        "url": os.environ["LOCAL_MSSQL_CDC_JDBC_URL"],
        "user": os.environ["LOCAL_MSSQL_JDBC_USERNAME"],
        "password": os.environ["LOCAL_MSSQL_JDBC_PASSWORD"],
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }
    # Align Spark JDBC timestamp literals with the fixture's UTC timestamps.
    os.environ["TZ"] = "UTC"
    spark = (
        SparkSession.builder.appName("local-mssql-cdc")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        show_native_changes(spark, options)
        show_watermark_changes(spark, options, args.since, until)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
