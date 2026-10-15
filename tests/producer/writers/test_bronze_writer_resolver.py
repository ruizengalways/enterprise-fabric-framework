"""Tests for Bronze-writer reference resolution."""

from __future__ import annotations

import sys
from types import ModuleType

import pytest

from enterprise_fabric_framework.producer.writers.base import BronzeWriteRequest
from enterprise_fabric_framework.producer.writers import (
    DeltaCommitEvidence,
    DefaultBronzeWriterResolver,
    DeltaEventLogWriter,
    DeltaSnapshotWriter,
    SparkDeltaCommitEvidenceResolver,
    SUPPORTED_BRONZE_WRITER_REFS,
)


def test_default_bronze_writer_resolver_owns_the_supported_writers() -> None:
    resolver = DefaultBronzeWriterResolver()

    assert SUPPORTED_BRONZE_WRITER_REFS == frozenset({"delta_event_log@1", "delta_snapshot@1"})
    assert resolver.supported_refs is SUPPORTED_BRONZE_WRITER_REFS
    assert isinstance(resolver.resolve("delta_event_log@1"), DeltaEventLogWriter)
    assert isinstance(resolver.resolve("delta_snapshot@1"), DeltaSnapshotWriter)


def test_default_bronze_writer_resolver_rejects_an_unknown_reference() -> None:
    with pytest.raises(LookupError, match="unsupported Bronze-writer reference"):
        DefaultBronzeWriterResolver().resolve("iceberg@1")


class _WriteBuilder:
    def __init__(self) -> None:
        self.options: list[tuple[str, str]] = []
        self.saved_table: str | None = None

    def format(self, value):
        assert value == "delta"
        return self

    def mode(self, value):
        assert value == "append"
        return self

    def option(self, key, value):
        self.options.append((key, value))
        return self

    def saveAsTable(self, relation):
        self.saved_table = relation


class _DataFrame:
    def __init__(self) -> None:
        self.write = _WriteBuilder()


@pytest.mark.parametrize("writer_type", (DeltaEventLogWriter, DeltaSnapshotWriter))
def test_delta_writer_appends_without_metadata_or_control_plane_identity(writer_type) -> None:
    assert set(BronzeWriteRequest.__dataclass_fields__) == {
        "dataframe",
        "target_table",
        "user_metadata",
    }
    dataframe = _DataFrame()
    result = writer_type().write(
        BronzeWriteRequest(dataframe=dataframe, target_table="bronze.actual_execution_target")
    )

    assert result is None
    assert dataframe.write.options == []
    assert dataframe.write.saved_table == "`bronze`.`actual_execution_target`"


def test_delta_writer_forwards_supplied_metadata_unchanged() -> None:
    dataframe = _DataFrame()
    metadata = (
        '{"operation_marker":"opaque/value","pipeline_run_id":"pipeline-1",'
        '"source_to_bronze_config_id":"producer-1"}'
    )

    DeltaEventLogWriter().write(
        BronzeWriteRequest(
            dataframe=dataframe,
            target_table="bronze.actual_execution_target",
            user_metadata=metadata,
        )
    )

    assert dataframe.write.options == [("userMetadata", metadata)]
    assert dataframe.write.saved_table == "`bronze`.`actual_execution_target`"


def test_spark_commit_evidence_requires_one_exact_metadata_match(monkeypatch) -> None:
    class Column:
        def __eq__(self, value):
            return ("userMetadata", value)

    class Functions(ModuleType):
        @staticmethod
        def col(name):
            assert name == "userMetadata"
            return Column()

    class Row:
        def asDict(self, *, recursive):
            assert recursive is True
            return {"version": 9}

    class History:
        def __init__(self, rows):
            self.rows = rows

        def where(self, predicate):
            assert predicate == ("userMetadata", metadata)
            return self

        def limit(self, value):
            assert value == 2
            return self

        def collect(self):
            return self.rows

    class Spark:
        def __init__(self, rows):
            self.rows = rows
            self.statements = []

        def sql(self, statement):
            self.statements.append(statement)
            return History(self.rows)

    class DataFrame:
        def __init__(self, rows):
            self.sparkSession = Spark(rows)

    sql_module = ModuleType("pyspark.sql")
    sql_module.functions = Functions("pyspark.sql.functions")
    pyspark_module = ModuleType("pyspark")
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    metadata = '{"operation_marker":"unique-1"}'
    dataframe = DataFrame([Row()])

    assert SparkDeltaCommitEvidenceResolver().resolve(
        dataframe,
        "bronze.actual_execution_target",
        metadata,
    ) == DeltaCommitEvidence(delta_version=9)
    assert dataframe.sparkSession.statements == [
        "DESCRIBE HISTORY `bronze`.`actual_execution_target`"
    ]

    duplicate = DataFrame([Row(), Row()])
    with pytest.raises(LookupError, match="exactly one"):
        SparkDeltaCommitEvidenceResolver().resolve(
            duplicate,
            "bronze.actual_execution_target",
            metadata,
        )
