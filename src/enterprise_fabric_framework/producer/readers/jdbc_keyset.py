"""Finite JDBC key ranges. Only key bounds and counts cross from Spark to the driver."""

from typing import Any

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy
from enterprise_fabric_framework.utils.temporal import utc_timestamp

from .reader import CapturedBatch, DataFrame


def _integer(value: object) -> int:
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError("cursor ID must be a signed 64-bit integer")
    return value


def _key(value: object, composite: bool) -> tuple:
    if not composite:
        return (_integer(value),)
    if not isinstance(value, list) or len(value) != 2:
        raise ValueError("COMPOSITE requires [UTC timestamp, integer ID]")
    return utc_timestamp(value[0]), _integer(value[1])


def _encode(key: tuple) -> int | list:
    if len(key) == 1:
        return key[0]
    return [key[0].isoformat(), key[1]]


def handles(config: SourceReadConfig) -> bool:
    return config.read_mode == "INCREMENTAL" and config.reader_options.get("cursor_policy") in (
        "NUMERIC", "COMPOSITE",
    )


def validate_options(config: SourceReadConfig, schema_policy: FrozenSchemaPolicy | None) -> None:
    options = config.reader_options
    composite = options["cursor_policy"] == "COMPOSITE"
    field = "cursor_columns" if composite else "cursor_column"
    if set(options) - {"cursor_policy", field, "initial_value", "batch_size"}:
        raise ValueError("unexpected JDBC cursor option")
    columns = options.get(field) if composite else [options.get(field)]
    if not isinstance(columns, list) or len(columns) != (2 if composite else 1):
        raise ValueError("wrong number of JDBC cursor columns")
    seen: set[str] = set()
    for name in columns:
        if not isinstance(name, str) or not name.strip() or "." in name or "`" in name:
            raise ValueError("expected a top-level JDBC cursor column")
        if name.casefold() in seen:
            raise ValueError("cursor columns must be distinct")
        seen.add(name.casefold())
        if schema_policy:
            schema_policy.validate_cursor_column(name)
    _key(options.get("initial_value"), composite)
    if "batch_size" in options and not 0 < _integer(options["batch_size"]) < 2**31:
        raise ValueError("batch_size must be a positive Spark limit")


def _schema_ref(composite: bool) -> str:
    return "cursor.composite@1" if composite else "cursor.numeric@1"


def _identity(config: SourceReadConfig) -> dict:
    options = config.reader_options
    return {
        "source": config.source_ref,
        "columns": options.get("cursor_columns", [options.get("cursor_column")]),
    }


def _spark_key(frame: DataFrame, columns: list[str]) -> Any:
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegralType, TimestampType

    if not isinstance(frame.schema[columns[-1]].dataType, IntegralType):
        raise ValueError("cursor ID column must be integral")
    if len(columns) == 2 and not isinstance(frame.schema[columns[0]].dataType, TimestampType):
        raise ValueError("first composite column must be a timestamp")
    # Validate in the query that consumes the key. A separate probe can race a source update.
    missing = frame[columns[-1]].isNull()
    if len(columns) == 2:
        missing = missing | frame[columns[0]].isNull()
    key = F.struct(*(frame[name].alias(f"k{i}") for i, name in enumerate(columns)))
    return F.when(missing, F.raise_error("null JDBC cursor key")).otherwise(key)


def _bound(values: tuple) -> Any:
    from pyspark.sql import functions as F

    return F.struct(*(F.lit(value).alias(f"k{i}") for i, value in enumerate(values)))


def _range_summary(frame: DataFrame, key: Any, lower: tuple) -> tuple[tuple, int]:
    """Return the greatest selected key and row count, retaining the lower bound on empty reads."""
    from pyspark.sql import functions as F

    maximum = F.max(key)
    count = F.count("*")
    if len(lower) == 2:
        # Format on Spark so the Python driver's timezone cannot shift a timestamp.
        if frame.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
            raise ValueError("COMPOSITE requires a UTC Spark session")
        timestamp, identifier, rows = frame.select(
            F.date_format(maximum.k0, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"), maximum.k1, count,
        ).first()
        return ((utc_timestamp(timestamp), identifier) if rows else lower), rows
    identifier, rows = frame.select(maximum.k0, count).first()
    return ((identifier,) if rows else lower), rows


def plan_range(config: SourceReadConfig, position: CursorPosition | None, snapshot) -> ReadPlan:
    options = config.reader_options
    policy = options["cursor_policy"]
    composite = policy == "COMPOSITE"
    identity = _identity(config)
    lower = _key(options["initial_value"], composite)
    if position is not None:
        if position.schema_ref != _schema_ref(composite) or any(
            position.payload.get(k) != v for k, v in identity.items()
        ):
            raise ValueError("checkpoint belongs to a different JDBC cursor")
        committed = _key(position.payload.get("key"), composite)
        if committed < lower:
            raise ValueError("checkpoint precedes initial_value")
        lower = committed

    frame = snapshot(config.source_ref)
    columns = identity["columns"]
    key = _spark_key(frame, columns)
    candidates = frame.where(key > _bound(lower)).select(key.alias("cursor_key"))
    if "batch_size" in options:
        candidates = candidates.orderBy("cursor_key").limit(options["batch_size"])
    upper, _ = _range_summary(candidates, candidates["cursor_key"], lower)
    return ReadPlan(payload={**identity, "after": _encode(lower), "through": _encode(upper)})


def read_range(config: SourceReadConfig, plan: ReadPlan, snapshot) -> CapturedBatch:
    policy = config.reader_options["cursor_policy"]
    composite = policy == "COMPOSITE"
    identity = _identity(config)
    if any(plan.payload.get(k) != v for k, v in identity.items()):
        raise ValueError("pinned range belongs to a different JDBC cursor")
    lower = _key(plan.payload.get("after"), composite)
    upper = _key(plan.payload.get("through"), composite)
    if lower > upper:
        raise ValueError("invalid pinned JDBC range")
    frame = snapshot(config.source_ref)
    key = _spark_key(frame, identity["columns"])
    selected = frame.where((key > _bound(lower)) & (key <= _bound(upper)))
    # Cut the JDBC lineage before computing progress so later actions cannot re-read the source.
    captured = selected.localCheckpoint(eager=True)
    actual, rows = _range_summary(captured, _spark_key(captured, identity["columns"]), lower)
    return CapturedBatch(
        captured,
        source_row_count=rows,
        next_position=CursorPosition(
            schema_ref=_schema_ref(composite), payload={**identity, "key": _encode(actual)},
        ),
    )
