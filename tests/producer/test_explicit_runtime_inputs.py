"""The data runtime works without any control manager or result handler."""

from datetime import datetime, timezone
import inspect

from enterprise_fabric_framework.producer.capture import DefaultCaptureMethodResolver
from enterprise_fabric_framework.producer.runtime import ProducerRuntime
from enterprise_fabric_framework.producer_api import BronzeRunStatus, SourceCursor
from tests.helpers import execution_template, prepared_execution
from tests.producer.test_runtime import _DataFrame, _Resolvers


def data_runtime(plan, events):
    resolvers = _Resolvers(plan, _DataFrame(), events)
    runtime = ProducerRuntime(
        execution_spec=prepared_execution(plan).execution_spec,
        reader=resolvers.source_reader,
        capture_method=DefaultCaptureMethodResolver().resolve(plan.capture_method_ref),
        schema_validator=resolvers.schema,
        quality_evaluator=resolvers.quality.resolve(plan.quality_rules),
        writer=resolvers.writer.resolve(plan.bronze_writer_ref),
        reconciliation_evaluator=resolvers.reconciliation.resolve(plan.reconciliation_rules),
    )
    return runtime, resolvers


def test_data_runtime_has_no_manager_dependency_and_accepts_explicit_metadata():
    plan = execution_template()
    events = []
    runtime, resolvers = data_runtime(plan, events)
    assert "control_plane" not in inspect.signature(ProducerRuntime).parameters
    assert "result_handler" not in inspect.signature(ProducerRuntime).parameters
    execution = prepared_execution(plan)
    boundary = runtime.prepare_source_boundary(
        execution, cursor=SourceCursor(),
        run_started_at=datetime.now(timezone.utc),
    )
    result = runtime.run(
        execution=execution, worker_id="dev", source_boundary=boundary,
        user_metadata="team-owned opaque audit value",
        before_publish=lambda: events.append("guard"),
    )
    assert result.status is BronzeRunStatus.SUCCEEDED
    assert resolvers.writer.writer.requests[0].user_metadata == "team-owned opaque audit value"
    assert events.count("guard") == 1
    assert not set(events) & {"claim", "cursor", "manifest", "terminal", "release"}


def test_direct_data_runtime_runs_without_lease_or_audit_options():
    plan = execution_template()
    runtime, resolvers = data_runtime(plan, [])
    result = runtime.run(
        execution=prepared_execution(plan), worker_id="dev", source_boundary=plan.boundary,
    )
    assert result.status is BronzeRunStatus.SUCCEEDED
    assert resolvers.writer.writer.requests[0].user_metadata is None


def test_explicit_before_publish_check_blocks_append():
    plan = execution_template()
    runtime, resolvers = data_runtime(plan, [])

    def guard():
        raise RuntimeError("pre-publication check failed")

    result = runtime.run(
        execution=prepared_execution(plan), worker_id="dev", source_boundary=plan.boundary,
        before_publish=guard,
    )
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.stage == "VALIDATE_FENCING"
    assert not resolvers.writer.writer.requests


def test_contradictory_explicit_boundary_fails_before_source_read():
    plan = execution_template()
    runtime, resolvers = data_runtime(plan, [])
    result = runtime.run(
        execution=prepared_execution(plan), worker_id="dev",
        source_boundary=plan.boundary.model_copy(update={"source_version": 99}),
    )
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "SOURCE_BOUNDARY_MISMATCH"
    assert resolvers.source_reader.read_count == 0
    assert not resolvers.writer.writer.requests


def test_watermark_data_execution_does_not_require_control_or_lease_resources():
    from enterprise_fabric_framework.producer_api import SourceCaptureMode

    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    plan.lease_resource_keys = ()
    runtime, resolvers = data_runtime(plan, [])
    execution = prepared_execution(plan)
    boundary = runtime.prepare_source_boundary(
        execution, cursor=SourceCursor(),
        run_started_at=datetime.now(timezone.utc),
    )
    result = runtime.run(execution=execution, worker_id="dev", source_boundary=boundary)
    assert result.status is BronzeRunStatus.SUCCEEDED
    assert len(resolvers.writer.writer.requests) == 1
