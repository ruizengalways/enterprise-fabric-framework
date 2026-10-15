from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from enterprise_fabric_framework.producer.capture import FullCapture, WatermarkCapture
from enterprise_fabric_framework.producer_api import (
    ProducerExecutionSpec,
    SourceCaptureMode,
    SourceCursor,
)
from tests.helpers import execution_template, prepared_execution

START = datetime(2026, 9, 3, tzinfo=timezone.utc)


def watermark_spec(**changes):
    spec = prepared_execution(
        execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    ).execution_spec
    return ProducerExecutionSpec.model_validate(
        {
            **spec.model_dump(),
            "boundary": None,
            "watermark_initial_value": "2026-09-01T00:00:00Z",
            "watermark_lookback_seconds": 7200,
            **changes,
        }
    )


def test_initial_watermark_uses_configured_baseline_and_run_start():
    boundary = WatermarkCapture().build_boundary(watermark_spec(), SourceCursor(), START)
    assert boundary.lower_bound == "2026-09-01T00:00:00+00:00"
    assert boundary.upper_bound == START.isoformat()
    assert boundary.source_version is None


@pytest.mark.parametrize(
    ("checkpoint", "expected"),
    [
        ("2026-09-02T00:00:00Z", "2026-09-01T22:00:00+00:00"),
        ("2026-09-01T01:00:00Z", "2026-09-01T00:00:00+00:00"),
        ("2026-09-02T10:00:00+10:00", "2026-09-01T22:00:00+00:00"),
    ],
)
def test_lookback_uses_current_cursor_and_clamps_to_initial(checkpoint, expected):
    cursor = SourceCursor(
        cursor_schema_ref="cursor.watermark@1",
        row_version=3,
        cursor_payload={"watermark": checkpoint},
    )
    boundary = WatermarkCapture().build_boundary(watermark_spec(), cursor, START)
    assert boundary.lower_bound == expected
    assert boundary.upper_bound == START.isoformat()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"watermark": 42},
        {"watermark": "2026-09-02T00:00:00"},
        {"watermark": "2026-09-04T00:00:00Z"},
        {"watermark": "2026-08-01T00:00:00Z"},
    ],
)
def test_invalid_persisted_cursor_fails_instead_of_resetting_progress(payload):
    cursor = SourceCursor(
        cursor_schema_ref="cursor.watermark@1", row_version=3, cursor_payload=payload
    )
    with pytest.raises(ValueError):
        WatermarkCapture().build_boundary(watermark_spec(), cursor, START)


@pytest.mark.parametrize(
    "changes",
    [
        {"watermark_initial_value": None},
        {"watermark_initial_value": "2026-09-01T00:00:00"},
        {"watermark_lookback_seconds": -1},
        {"watermark_lookback_seconds": True},
    ],
)
def test_bad_watermark_configuration_fails_contract_validation(changes):
    with pytest.raises(ValidationError):
        watermark_spec(**changes)


def test_full_capture_needs_no_cursor_or_watermark_configuration():
    spec = prepared_execution(execution_template()).execution_spec.model_copy(
        update={"boundary": None}
    )
    boundary = FullCapture().build_boundary(spec, SourceCursor(), START)
    assert boundary.lower_bound is None
    assert boundary.upper_bound is None
    assert boundary.source_version is None
