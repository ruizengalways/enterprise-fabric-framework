from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, sentinel

import pytest

from enterprise_fabric_framework.producer.capture import CaptureRequest, SqlServerCdcCapture
from enterprise_fabric_framework.producer.capture.sql_server_cdc import SQL_SERVER_CDC_CURSOR_REF
from enterprise_fabric_framework.producer.contracts import SourceCursor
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


def _capture(cursor: SourceCursor):
    return SqlServerCdcCapture().build_boundary(
        CaptureRequest("dbo_customer", "sql_server_cdc", "CDC"),
        cursor,
        datetime.now(UTC),
    )


def _checkpoint(position: int, version: int):
    return SourceCursor(
        cursor_schema_ref=SQL_SERVER_CDC_CURSOR_REF,
        cursor_payload={"lsn": _lsn(position), "source_version": version},
        row_version=1,
    )


def test_cdc_prepares_and_reads_the_complete_interval_after_committed_lsn():
    reader, jdbc_options = _reader()
    loader = jdbc_options.return_value
    metadata = Mock()
    metadata.first.side_effect = [_positions(3, 5, 1), _positions(3, 9, 6), _positions(3, 10, 10)]
    loader.load.side_effect = [metadata, metadata, metadata, sentinel.change_rows]

    first = reader.prepare_boundary("dbo_customer", _capture(SourceCursor()))
    assert (first.lower_bound, first.upper_bound) == (_lsn(3), _lsn(5))
    assert first.source_version is not None
    resumed = reader.prepare_boundary(
        "dbo_customer", _capture(_checkpoint(5, first.source_version))
    )
    assert (resumed.lower_bound, resumed.upper_bound) == (_lsn(6), _lsn(9))
    args = {
        "table_name": "dbo_customer", "lower_bound": resumed.lower_bound,
        "upper_bound": resumed.upper_bound, "version": first.source_version,
    }
    result = reader.read("CDC", **args)

    assert result.dataframe is sentinel.change_rows
    assert result.evidence.arguments == args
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
    first = reader.prepare_boundary("dbo_customer", _capture(SourceCursor()))
    assert first.source_version is not None

    with pytest.raises(SourceReaderError, match=code) as error:
        reader.prepare_boundary("dbo_customer", _capture(_checkpoint(5, first.source_version)))
    assert not error.value.retryable


def test_caught_up_cdc_uses_an_empty_query_with_the_capture_schema():
    reader, jdbc_options = _reader()
    loader = jdbc_options.return_value
    metadata = Mock()
    metadata.first.side_effect = [_positions(3, 5, 1), _positions(3, 5, 6), _positions(3, 5, 6)]
    loader.load.side_effect = [metadata, metadata, metadata, sentinel.empty_change_rows]
    instance = "customer's ] daily"

    first = reader.prepare_boundary(instance, _capture(SourceCursor()))
    assert first.source_version is not None
    empty = reader.prepare_boundary(instance, _capture(_checkpoint(5, first.source_version)))
    result = reader.read(
        "CDC", table_name=instance, lower_bound=empty.lower_bound,
        upper_bound=empty.upper_bound, version=first.source_version,
    )

    assert result.dataframe is sentinel.empty_change_rows
    queries = [call.kwargs["query"] for call in jdbc_options.call_args_list]
    assert all("N'customer''s ] daily'" in query for query in queries[:-1])
    assert queries[-1] == (
        f"SELECT * FROM [cdc].[fn_cdc_get_all_changes_customer's ]] daily]"
        f"({_lsn(5)}, {_lsn(5)}, N'all update old') WHERE 1 = 0"
    )
