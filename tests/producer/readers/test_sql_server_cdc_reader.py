from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, sentinel

import pytest

from enterprise_fabric_framework.producer.contracts import CursorPosition, SourceReadConfig
from enterprise_fabric_framework.producer.readers.sql_server_cdc_reader import SQL_SERVER_CDC_CURSOR_REF
from enterprise_fabric_framework.producer.readers import SqlServerCdcReader
from enterprise_fabric_framework.producer.readers.reader import SourceReaderError


def _lsn(position: int) -> str:
    return f"0x{position:020x}"


def _reader():
    spark = Mock()
    jdbc = spark.read.format.return_value
    reader = SqlServerCdcReader(
        spark, url="jdbc:sqlserver://source", username="user", password="pw"
    )
    return reader, jdbc.options


def _positions(minimum: int, maximum: int, next_position: int, identity: str = "db:1"):
    return SimpleNamespace(
        min_lsn=_lsn(minimum),
        max_lsn=_lsn(maximum),
        next_lsn=_lsn(next_position),
        instance_identity=identity,
    )


def _plan(reader, position=None, *, instance="dbo_customer"):
    config = SourceReadConfig(source_ref=instance, read_mode="INCREMENTAL", reader_options={"cursor_policy": "LSN"})
    assert reader.validate_config(config, schema_policy=None).requires_checkpoint
    return reader.plan_read(config, position=position, started_at=datetime.now(UTC))


def _checkpoint(position: int, version: int):
    return CursorPosition(
        schema_ref=SQL_SERVER_CDC_CURSOR_REF,
        payload={"lsn": _lsn(position), "source_version": version},
    )


def test_cdc_prepares_and_reads_the_complete_interval_after_committed_lsn():
    reader, jdbc_options = _reader()
    loader = jdbc_options.return_value
    metadata = Mock()
    metadata.first.side_effect = [_positions(3, 5, 1), _positions(3, 9, 6), _positions(3, 10, 10)]
    loader.load.side_effect = [metadata, metadata, metadata, sentinel.change_rows]

    first = _plan(reader)
    assert (first.payload["lower_bound"], first.payload["upper_bound"]) == (_lsn(3), _lsn(5))
    assert first.payload["source_version"] is not None
    resumed = _plan(reader, _checkpoint(5, first.payload["source_version"]))
    assert (resumed.payload["lower_bound"], resumed.payload["upper_bound"]) == (_lsn(6), _lsn(9))
    result = reader.read_batch(SourceReadConfig(source_ref="dbo_customer", read_mode="INCREMENTAL", reader_options={"cursor_policy": "LSN"}), plan=resumed)

    assert result.dataframe is sentinel.change_rows
    assert result.next_position == _checkpoint(9, first.payload["source_version"])
    assert f"({_lsn(6)}, {_lsn(9)}, N'all update old')" in jdbc_options.call_args.kwargs["query"]


@pytest.mark.parametrize(
    ("positions", "code"),
    [
        (_positions(7, 9, 6), "CDC_RETENTION_GAP"),
        (_positions(3, 9, 6, "db:2"), "CDC_CAPTURE_INSTANCE_CHANGED"),
    ],
)
def test_cdc_reports_gap_or_changed_capture_instance(positions, code):
    reader, jdbc_options = _reader()
    jdbc_options.return_value.load.return_value.first.side_effect = [_positions(3, 5, 1), positions]
    first = _plan(reader)
    assert first.payload["source_version"] is not None

    with pytest.raises(SourceReaderError, match=code) as error:
        _plan(reader, _checkpoint(5, first.payload["source_version"]))
    assert not error.value.retryable


def test_caught_up_cdc_uses_an_empty_query_with_the_capture_schema():
    reader, jdbc_options = _reader()
    loader = jdbc_options.return_value
    metadata = Mock()
    metadata.first.side_effect = [_positions(3, 5, 1), _positions(3, 5, 6), _positions(3, 5, 6)]
    loader.load.side_effect = [metadata, metadata, metadata, sentinel.empty_change_rows]
    instance = "customer's ] daily"

    first = _plan(reader, instance=instance)
    assert first.payload["source_version"] is not None
    empty = _plan(reader, _checkpoint(5, first.payload["source_version"]), instance=instance)
    result = reader.read_batch(SourceReadConfig(source_ref=instance, read_mode="INCREMENTAL", reader_options={"cursor_policy": "LSN"}), plan=empty)

    assert result.dataframe is sentinel.empty_change_rows
    queries = [call.kwargs["query"] for call in jdbc_options.call_args_list]
    assert all("N'customer''s ] daily'" in query for query in queries[:-1])
    assert queries[-1] == (
        f"SELECT * FROM [cdc].[fn_cdc_get_all_changes_customer's ]] daily]"
        f"({_lsn(5)}, {_lsn(5)}, N'all update old') WHERE 1 = 0"
    )
