import pytest
from pydantic import ValidationError

from enterprise_fabric_framework.producer.capture import (
    DefaultCaptureMethodResolver,
    FullCapture,
    SqlServerCdcCapture,
    WatermarkCapture,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeManifestResult,
    ProducerExecutionSpec,
    SourceReadEvidence,
)


@pytest.mark.parametrize(
    ("reference", "implementation"),
    [
        ("full_snapshot", FullCapture),
        ("timestamp_watermark", WatermarkCapture),
        ("sql_server_cdc_lsn", SqlServerCdcCapture),
        ("full@1", FullCapture),
        ("watermark@1", WatermarkCapture),
        ("sql_server_cdc@1", SqlServerCdcCapture),
    ],
)
def test_default_resolver_selects_advertised_capture(reference, implementation):
    resolver = DefaultCaptureMethodResolver()
    assert reference in resolver.supported_refs
    assert isinstance(resolver.resolve(reference), implementation)


def test_unknown_reference_is_rejected_without_falling_back_to_a_default():
    with pytest.raises(LookupError, match="unsupported capture-method reference"):
        DefaultCaptureMethodResolver().resolve("missing_watermark")


@pytest.mark.parametrize(
    ("mode", "implementation"),
    [
        ("FULL", FullCapture),
        ("WATERMARK", WatermarkCapture),
        ("CDC", SqlServerCdcCapture),
    ],
)
def test_default_capture_policy_can_be_selected_by_mode(mode, implementation):
    assert isinstance(DefaultCaptureMethodResolver().resolve_for_mode(mode), implementation)


@pytest.mark.parametrize("version", ["current", "previous", "legacy"])
def test_prepared_watermark_serializes_the_current_configuration_names(version):
    data = {
        "source_reader": "bike_delta_sharing",
        "source_ref": "share.schema.bike_trips",
        "bronze_target": "bronze.bike_trips",
        "bronze_writer": "delta_event_log@1",
        "read_mode": "WATERMARK",
        "watermark_column": "modified_at",
        "boundary": {
            "source_boundary_ref": "capture://bike_trips",
            "lower_bound": "2026-09-24T00:00:00Z",
            "upper_bound": "2026-09-25T00:00:00Z",
        },
        "schema_policy": {"schema_ref": "bike_trips", "mode": "STRICT", "columns": []},
    }
    if version in ("previous", "legacy"):
        data["bronze_representation"] = "EVENT_LOG"
    if version == "legacy":
        data["source_reader_name"] = data.pop("source_reader")
        data["capture_mode"] = data.pop("read_mode")
        data["source_object_ref"] = data.pop("source_ref")
        data["bronze_relation_ref"] = data.pop("bronze_target")
        data["bronze_writer_ref"] = data.pop("bronze_writer")
        data["capture_method_ref"] = "watermark@1"

    prepared = ProducerExecutionSpec.model_validate(data)

    assert ProducerExecutionSpec.from_json(prepared.to_json()) == prepared
    assert prepared.source_reader == "bike_delta_sharing"
    assert prepared.source_ref == "share.schema.bike_trips"
    assert prepared.read_mode == "WATERMARK"
    assert prepared.bronze_target == "bronze.bike_trips"
    assert prepared.bronze_writer == "delta_event_log@1"
    assert {
        "source_reader_name", "capture_mode", "source_object_ref", "bronze_relation_ref",
        "bronze_writer_ref", "capture_method_ref", "bronze_representation",
    }.isdisjoint(prepared.model_dump())
    assert prepared.boundary is not None
    assert prepared.boundary.upper_bound == "2026-09-25T00:00:00+00:00"
    with pytest.raises(ValidationError, match="legacy capture method differs"):
        ProducerExecutionSpec.model_validate({**data, "capture_method_ref": "custom_watermark"})


def test_legacy_source_read_evidence_can_be_read_using_source_ref():
    evidence = SourceReadEvidence.model_validate({
        "pipeline_run_id": "run",
        "source_to_bronze_config_id": "bike",
        "source_object_ref": "share.schema.bike_trips",
        "capture_mode": "FULL",
        "boundary": {"source_boundary_ref": "capture://bike_trips"},
    })

    assert evidence.source_ref == "share.schema.bike_trips"
    assert "source_object_ref" not in evidence.model_dump()


def test_legacy_bronze_manifest_can_be_read_using_the_current_target_name():
    manifest = BronzeManifestResult.model_validate({
        "pipeline_run_id": "run",
        "source_to_bronze_config_id": "bike",
        "bronze_relation_ref": "bronze.bike_trips",
        "completion_state": "COMPLETE",
        "source_boundary_ref": "capture://bike_trips",
    })

    assert manifest.bronze_target == "bronze.bike_trips"
    assert "bronze_relation_ref" not in manifest.model_dump()
