import sys
from types import SimpleNamespace

import pytest

from enterprise_fabric_framework.connector import DeltaSharingConnector
from enterprise_fabric_framework.producer.capture import WatermarkCapture
from enterprise_fabric_framework.producer.readers import DeltaSharingReader, JdbcReader
from enterprise_fabric_framework.producer.runtime import _source_read_request
from enterprise_fabric_framework.producer_api import SourceBoundary, SourceCursor
from tests.producer.capture.test_capture import START, watermark_spec
from tests.producer.readers.test_reader import _DataFrame, _SparkSession


@pytest.mark.parametrize("connection", ["jdbc", "delta_sharing"])
def test_same_capture_policy_composes_with_both_real_readers(monkeypatch, connection):
    calls = []
    monkeypatch.setitem(
        sys.modules,
        "delta_sharing",
        SimpleNamespace(
            get_table_version=lambda path: calls.append(path) or 17,
        ),
    )
    dataframe = _DataFrame()
    spark = _SparkSession(dataframe)
    if connection == "jdbc":
        reader = JdbcReader(spark, url="jdbc:test", username="user", password="secret")
        spec = watermark_spec(source_object_ref="crm.customer", source_reader_name="crm_jdbc")
    else:
        reader = DeltaSharingReader(spark, profile_path="/runtime/profile.share")
        spec = watermark_spec()

    boundary = WatermarkCapture().build_boundary(spec, SourceCursor(), START)
    boundary = reader.prepare_boundary(spec.source_object_ref, boundary)
    result = reader.read(_source_read_request(spec.model_copy(update={"boundary": boundary})))

    assert result.dataframe is dataframe
    assert dataframe.predicate.value == (
        "(modified_at >= 2026-09-01T00:00:00+00:00) AND (modified_at < 2026-09-03T00:00:00+00:00)"
    )
    if connection == "delta_sharing":
        assert calls == ["/runtime/profile.share#share.crm.customer"]
        assert boundary.source_version == 17
        assert spark.read.option_values["versionAsOf"] == 17
    else:
        assert calls == []
        assert boundary.source_version is None
        assert "versionAsOf" not in spark.read.option_values


def test_delta_reader_honors_already_pinned_boundary_without_querying_provider(monkeypatch):
    def unexpected(_):
        pytest.fail("an already pinned boundary does not require a new version query")

    monkeypatch.setitem(sys.modules, "delta_sharing", SimpleNamespace(get_table_version=unexpected))
    reader = DeltaSharingReader(_SparkSession(_DataFrame()), profile_path="/profile")
    boundary = SourceBoundary(source_version=17, source_boundary_ref="source://17")
    assert reader.prepare_boundary("share.crm.customer", boundary) is boundary


@pytest.mark.parametrize("version", [True, -1, "17", None])
def test_connector_rejects_invalid_provider_version(monkeypatch, version):
    monkeypatch.setitem(
        sys.modules, "delta_sharing", SimpleNamespace(get_table_version=lambda _: version)
    )
    connector = DeltaSharingConnector(_SparkSession(_DataFrame()), "/profile")
    with pytest.raises(ValueError, match="invalid Delta Sharing table version"):
        connector.table_version("share.crm.customer")
