"""Read the public USGS M2.5+ past-day feed."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

from .api_client import ApiClient
from .connection_health import ConnectionHealth
from .reader import SourceReader

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

SOURCE_OBJECT = "usgs.earthquakes_m25_day"
FEED_PATH = "/earthquakes/feed/v1.0/summary/2.5_day.geojson"
FEED_SCHEMA = """
    features ARRAY<STRUCT<
        id: STRING,
        properties: STRUCT<mag: DOUBLE, place: STRING, time: BIGINT, updated: BIGINT>
    >>
"""


class UsgsApiReader(SourceReader):
    """Expose the full current GeoJSON feed as a Spark DataFrame.

    Supply a Spark session for reads. The health check only requires HTTP access.
    """

    supported_capture_modes = {"full": "read_full"}
    source_object = SOURCE_OBJECT

    def __init__(self, spark: SparkSession | None = None) -> None:
        self._spark = spark
        self._client = ApiClient(
            "https://earthquake.usgs.gov",
            health_path="/fdsnws/event/1/version",
            timeout_seconds=15,
        )

    def health(self) -> ConnectionHealth:
        return replace(self._client.health(), connector_type=type(self).__name__)

    def read_full(self, table_name: str, *, version: int | None = None) -> DataFrame:
        self._validate_read_full(table_name, version=version)
        return self.snapshot(table_name)

    def _validate_read_full(self, table_name: str, *, version: int | None = None) -> None:
        self._validate_source_object(table_name)
        if version is not None:
            raise ValueError("The USGS feed does not support source-version reads")

    def _validate_source_object(self, table_name: str) -> None:
        if table_name != self.source_object:
            raise ValueError(f"USGS reader supports {self.source_object!r}")

    def snapshot(self, table_name: str) -> DataFrame:
        self._validate_source_object(table_name)
        if self._spark is None:
            raise RuntimeError("USGS data reads require a Spark session")

        from pyspark.sql import functions as F

        response = self._client.new_session().request("GET", FEED_PATH)
        if response.status_code != 200:
            raise RuntimeError(f"USGS feed returned HTTP {response.status_code}")

        # Parse the raw response in Spark, then expand its features into rows.
        body = F.lit(response.body.decode("utf-8"))
        feed = self._spark.range(1).select(
            F.from_json(body, FEED_SCHEMA, {"mode": "FAILFAST"}).alias("feed"),
        )
        features = F.coalesce(
            F.col("feed.features"), F.raise_error(F.lit("USGS feed has no features array")),
        )
        return feed.select(F.explode(features).alias("event")).select(
            F.col("event.id").alias("event_id"),
            F.col("event.properties.mag").alias("magnitude"),
            F.col("event.properties.place").alias("place"),
            F.timestamp_millis("event.properties.time").alias("event_at"),
            F.timestamp_millis("event.properties.updated").alias("updated_at"),
        )


__all__ = ["SOURCE_OBJECT", "UsgsApiReader"]
