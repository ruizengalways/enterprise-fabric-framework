from datetime import UTC, datetime
import sys
from types import SimpleNamespace

import pytest

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.producer.readers import DeltaSharingReader, JdbcReader
from tests.producer.readers.test_reader import _DataFrame, _SparkSession

START = datetime(2026, 12, 12, 11, tzinfo=UTC)


@pytest.mark.parametrize("sharing", [False, True])
def test_timestamp_readers_pin_and_read_the_same_interval(monkeypatch, sharing):
    called = []
    monkeypatch.setitem(
        sys.modules, "delta_sharing",
        SimpleNamespace(get_table_version=lambda path: called.append(path) or 17),
    )
    dataframe = _DataFrame()
    spark = _SparkSession(dataframe)
    reader = (
        DeltaSharingReader(spark, profile_path="/runtime/profile.share") if sharing
        else JdbcReader(spark, url="jdbc:test", username="user", password="secret")
    )
    config = SourceReadConfig(
        source_ref="share.crm.customer" if sharing else "crm.customer",
        read_mode="INCREMENTAL", reader_options={
            "cursor_policy": "TIMESTAMP", "cursor_column": "modified_at", "initial_value": "2026-12-12T09:00:00Z",
            "lookback_seconds": 300,
        },
    )
    snapshot = SourceReadConfig(source_ref=config.source_ref, read_mode="FULL")
    assert reader.validate_config(snapshot, schema_policy=None) is False
    assert reader.validate_config(config, schema_policy=None) is True
    committed = CursorPosition(
        schema_ref="cursor.timestamp_watermark@1", payload={"watermark": "2026-12-12T10:00:00Z"},
    )
    plan = reader.plan_read(config, position=committed, started_at=START)
    batch = reader.read_batch(config, plan=ReadPlan.from_json(plan.to_json()))
    assert batch.dataframe is dataframe
    assert batch.next_position.payload["watermark"] == START.isoformat()
    assert dataframe.predicate.value == (
        "(modified_at >= 2026-12-12T09:55:00+00:00) AND (modified_at < 2026-12-12T11:00:00+00:00)"
    )
    if sharing:
        assert called == ["/runtime/profile.share#share.crm.customer"]
        assert spark.read.option_values["versionAsOf"] == 17
    else:
        assert called == []
        assert "versionAsOf" not in spark.read.option_values


@pytest.mark.parametrize("version", [True, -1, "17", None])
def test_delta_reader_refuses_an_invalid_provider_version(monkeypatch, version):
    monkeypatch.setitem(
        sys.modules, "delta_sharing", SimpleNamespace(get_table_version=lambda _: version),
    )
    reader = DeltaSharingReader(_SparkSession(_DataFrame()), profile_path="/profile")
    config = SourceReadConfig(source_ref="share.crm.customer", read_mode="FULL")
    with pytest.raises(ValueError, match="invalid Delta Sharing table version"):
        reader.plan_read(config, position=None, started_at=START)


def test_first_timestamp_read_and_lookback_clamp():
    reader = JdbcReader(_SparkSession(_DataFrame()), url="jdbc:test", username="user", password="secret")
    config = SourceReadConfig(source_ref="crm.customer", read_mode="INCREMENTAL", reader_options={
        "cursor_policy": "TIMESTAMP", "cursor_column": "modified_at", "initial_value": "2026-12-12T09:00:00Z",
        "lookback_seconds": 300,
    })
    committed = CursorPosition(
        schema_ref="cursor.timestamp_watermark@1", payload={"watermark": "2026-12-12T09:03:00Z"},
    )
    for position in (None, committed):
        plan = reader.plan_read(config, position=position, started_at=START)
        assert plan.payload["lower_bound"] == "2026-12-12T09:00:00Z"


def test_read_positions_and_plans_accept_compound_json_with_size_limit():
    payload = {"position": {"timestamp": "2026-12-12T10:00:00Z", "id": 4}}
    assert ReadPlan(payload=payload).payload == payload
    assert CursorPosition(schema_ref="cursor.custom@1", payload=payload).payload == payload
    with pytest.raises(ValueError, match="16 KiB"):
        ReadPlan(payload={"key": "€" * 6000})
    with pytest.raises(ValueError):
        CursorPosition(schema_ref="cursor.custom@1", payload={"malformed": float("nan")})
