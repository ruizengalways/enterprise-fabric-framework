from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from enterprise_fabric_framework.producer.capture import SqlServerCdcCapture
from enterprise_fabric_framework.producer.contracts import ProducerExecutionSpec
from enterprise_fabric_framework.producer.readers.connection_health import (
    ConnectionHealth,
    ConnectionHealthStatus,
)
from enterprise_fabric_framework.producer.readers.delta_sharing_reader import DeltaSharingReader
from enterprise_fabric_framework.producer.readers.jdbc_reader import JdbcReader
from enterprise_fabric_framework.producer.readers.postgres_cdc_reader import PostgresCdcReader
from enterprise_fabric_framework.producer.readers.reader import (
    SnapshotSourceReader,
    SourceReader,
)
from enterprise_fabric_framework.producer.runtime import ProducerRuntime, ProducerRuntimeError
from enterprise_fabric_framework.producer.writers.event_log import DeltaEventLogWriter
from enterprise_fabric_framework.schema import SparkSchemaValidator


class _Predicate:
    def __init__(self, value: str) -> None:
        self.value = value

    def __and__(self, other: _Predicate) -> _Predicate:
        return _Predicate(f"({self.value}) AND ({other.value})")


class _Column:
    def __init__(self, name: str) -> None:
        self._name = name

    def __ge__(self, value: object) -> _Predicate:
        return _Predicate(f"{self._name} >= {value}")

    def __lt__(self, value: object) -> _Predicate:
        return _Predicate(f"{self._name} < {value}")


class _DataFrame:
    def __init__(self) -> None:
        self.predicate: _Predicate | None = None

    def __getitem__(self, column_name: str) -> _Column:
        return _Column(column_name)

    def where(self, predicate: _Predicate) -> _DataFrame:
        self.predicate = predicate
        return self


class _SparkReader:
    def __init__(self, dataframe: _DataFrame) -> None:
        self._dataframe = dataframe
        self.format_name: str | None = None
        self.loaded_path: str | None = None
        self.option_values: dict[str, object] = {}

    def format(self, format_name: str) -> _SparkReader:
        self.format_name = format_name
        return self

    def option(self, name: str, value: object) -> _SparkReader:
        self.option_values[name] = value
        return self

    def options(self, **values: object) -> _SparkReader:
        self.option_values.update(values)
        return self

    def load(self, path: str | None = None) -> _DataFrame:
        self.loaded_path = path
        return self._dataframe


class _SparkSession:
    def __init__(self, dataframe: _DataFrame) -> None:
        self.read = _SparkReader(dataframe)


class _SnapshotSource:
    def __init__(self, dataframe: _DataFrame) -> None:
        self.dataframe = dataframe
        self.table_name: str | None = None

    def read(self, table_name: str) -> _DataFrame:
        self.table_name = table_name
        return self.dataframe

    def health(self) -> ConnectionHealth:
        return ConnectionHealth(type(self).__name__, ConnectionHealthStatus.HEALTHY)


class SourceReaderTests(unittest.TestCase):
    def test_delta_sharing_reader_declares_modes_and_rejects_cdc_before_spark(self) -> None:
        spark = _SparkSession(_DataFrame())
        reader = DeltaSharingReader(spark, profile_path="profile.json")
        self.assertEqual(
            DeltaSharingReader.supported_capture_modes,
            {"full": "read_full", "watermark": "read_watermark"},
        )
        with self.assertRaisesRegex(
            NotImplementedError, r"DeltaSharingReader does not support CDC.*FULL, WATERMARK",
        ):
            reader.read("CDC", table_name="share.schema.bike_trips", lower_bound=1, upper_bound=2)
        self.assertIsNone(spark.read.format_name)

    def test_runtime_rejects_a_mode_outside_the_readers_capabilities_at_preflight(self) -> None:
        spec = ProducerExecutionSpec.model_validate({
            "source_reader": "bike_delta_sharing",
            "source_ref": "share.schema.bike_trips",
            "bronze_target": "bronze.bike_trips",
            "bronze_writer": "delta_event_log@1",
            "read_mode": "CDC",
            "schema_policy": {"schema_ref": "bike_trips", "mode": "STRICT", "columns": []},
        })
        spark = _SparkSession(_DataFrame())

        with self.assertRaises(ProducerRuntimeError) as error:
            ProducerRuntime(
                execution_spec=spec,
                reader=DeltaSharingReader(spark, profile_path="profile.json"),
                capture_method=SqlServerCdcCapture(),
                writer=DeltaEventLogWriter(),
                schema_validator=SparkSchemaValidator(),
                quality_evaluator=None,
                reconciliation_evaluator=None,
            )

        self.assertEqual(error.exception.code, "READER_CAPTURE_MODE_UNSUPPORTED")
        self.assertEqual(error.exception.stage, "VALIDATE_CAPABILITIES")
        self.assertIsNone(spark.read.format_name)

    def test_delta_sharing_full_read_calls_subclass_at_the_pinned_version(self) -> None:
        dataframe = _DataFrame()

        class BikeDeltaSharingReader(DeltaSharingReader):
            def read_full(self, table_name: str, *, version: int):
                self.full_read = (table_name, version)
                return dataframe

        reader = BikeDeltaSharingReader(_SparkSession(_DataFrame()), profile_path="profile.json")
        args = {"table_name": "share.schema.bike_trips", "version": 17}

        result = reader.read("FULL", **args)

        self.assertEqual(reader.full_read, ("share.schema.bike_trips", 17))
        self.assertIs(result.dataframe, dataframe)
        self.assertEqual(result.evidence.arguments, args)

    def test_delta_sharing_reader_pins_the_version_for_spark(self) -> None:
        dataframe = _DataFrame()
        spark = _SparkSession(dataframe)
        reader = DeltaSharingReader(spark, profile_path="profile.json")
        result = reader.read(
            "watermark", table_name="share.schema.customer", watermark_column="modified_at",
            lower_bound="2026-09-24T00:00:00Z",
            upper_bound="2026-09-25T00:00:00Z",
            version=17,
        )

        self.assertIs(result.dataframe, dataframe)
        self.assertEqual(spark.read.format_name, "deltaSharing")
        self.assertEqual(spark.read.loaded_path, "profile.json#share.schema.customer")
        self.assertEqual(spark.read.option_values, {"versionAsOf": 17})
        self.assertIsNotNone(dataframe.predicate)

    def test_snapshot_reader_reads_the_configured_source(self) -> None:
        dataframe = _DataFrame()
        source = _SnapshotSource(dataframe)
        reader = SnapshotSourceReader(source)
        args = {"table_name": "crm.customer", "version": "42"}
        result = reader.read("FULL", **args)

        self.assertIs(result.dataframe, dataframe)
        self.assertEqual(source.table_name, "crm.customer")
        self.assertEqual(result.evidence.arguments, args)
        self.assertIsNone(result.evidence.source_row_count)
        self.assertEqual(reader.health(), source.health())

    def test_jdbc_reader_executes_a_bounded_watermark_read(self) -> None:
        dataframe = _DataFrame()
        spark = _SparkSession(dataframe)
        reader = JdbcReader(
            spark,
            url="jdbc:sqlserver://crm.example:1433;databaseName=crm",
            username="runtime-user",
            password="runtime-password",
            options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"},
        )
        result = reader.read(
            "WATERMARK", table_name="dbo.customer", watermark_column="modified_at",
            lower_bound="2026-09-24T00:00:00Z",
            upper_bound="2026-09-25T00:00:00Z",
        )

        self.assertIs(result.dataframe, dataframe)
        self.assertEqual(spark.read.format_name, "jdbc")
        self.assertIsNone(spark.read.loaded_path)
        self.assertEqual(
            spark.read.option_values,
            {
                "url": "jdbc:sqlserver://crm.example:1433;databaseName=crm",
                "dbtable": "dbo.customer",
                "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "user": "runtime-user",
                "password": "runtime-password",
            },
        )
        self.assertEqual(
            dataframe.predicate.value if dataframe.predicate else None,
            "(modified_at >= 2026-09-24T00:00:00Z) AND (modified_at < 2026-09-25T00:00:00Z)",
        )

    def test_jdbc_reader_rejects_a_source_version_it_cannot_prove(self) -> None:
        reader = JdbcReader(
            _SparkSession(_DataFrame()),
            url="jdbc:sqlserver://crm.example:1433",
            username="runtime-user",
            password="runtime-password",
        )
        with self.assertRaisesRegex(ValueError, "does not support source-version"):
            reader.read("FULL", table_name="dbo.customer", version=17)

    def test_delta_sharing_health_uses_table_metadata(self) -> None:
        protocol = pytest.importorskip("delta_sharing.protocol")
        reader = DeltaSharingReader(
            None,
            profile_path="profile.json",
            health_check_resource="share.schema.customer",
        )
        profile = SimpleNamespace(endpoint="https://sharing.example.test", bearer_token="token")
        with (
            patch.object(protocol.DeltaSharingProfile, "read_from_file", return_value=profile),
            patch(
                "enterprise_fabric_framework.producer.readers.delta_sharing_reader.ApiClient",
                autospec=True,
            ) as client,
        ):
            client.return_value.health.return_value = ConnectionHealth(
                "ApiClient", ConnectionHealthStatus.HEALTHY,
            )
            result = reader.health()

        client.assert_called_once_with(
            "https://sharing.example.test", access_token="token",
            health_path="/shares/share/schemas/schema/tables/customer/metadata", timeout_seconds=8,
        )
        self.assertEqual(result.connector_type, "DeltaSharingReader")
        self.assertEqual(result.status, ConnectionHealthStatus.HEALTHY)
        self.assertEqual(result.resource_ref, "share.schema.customer")

    def test_source_reader_health_defaults_to_not_configured(self) -> None:
        health = SourceReader().health()

        self.assertEqual(health.status, ConnectionHealthStatus.NOT_CONFIGURED)

    def test_delta_sharing_rejects_invalid_arguments_before_spark(self) -> None:
        spark = _SparkSession(_DataFrame())
        reader = DeltaSharingReader(spark, profile_path="profile.json")
        args = {"table_name": "share.schema.bike_trips", "version": True}
        with self.assertRaisesRegex(ValueError, "nonnegative integer source version"):
            reader.read("FULL", **args)
        with self.assertRaisesRegex(ValueError, "nonnegative integer source version"):
            reader.validate_read("FULL", **args)
        with self.assertRaisesRegex(TypeError, "version"):
            reader.read("FULL", table_name="share.schema.bike_trips", versoin=17)
        with self.assertRaisesRegex(TypeError, "version"):
            reader.validate_read("FULL", table_name="share.schema.bike_trips", versoin=17)
        self.assertIsNone(spark.read.format_name)

    def test_snapshot_reader_rejects_a_watermark_read(self) -> None:
        with self.assertRaisesRegex(NotImplementedError, "does not support WATERMARK"):
            SnapshotSourceReader(_SnapshotSource(_DataFrame())).read("WATERMARK", table_name="crm.customer")

    def test_postgres_cdc_dispatches_its_own_keyword_arguments(self) -> None:
        dataframe = _DataFrame()
        reader = PostgresCdcReader(
            None, url="jdbc:test", username="tester", password="test", slot_name="customer_slot",
        )
        args = {"table_name": "public.customer", "after_lsn": "0/1", "until_lsn": "0/2"}
        reader.validate_read("CDC", **args)
        with self.assertRaisesRegex(ValueError, "invalid PostgreSQL WAL position"):
            reader.read("CDC", **(args | {"until_lsn": "bad"}))

        with patch.object(reader, "_query", side_effect=[
            SimpleNamespace(first=lambda: SimpleNamespace(confirmed_lsn="0/1", flushed_lsn="0/2")),
            dataframe,
        ]):
            result = reader.read("cdc", **args)

        self.assertIs(result.dataframe, dataframe)
        self.assertEqual(result.evidence.arguments, args)
