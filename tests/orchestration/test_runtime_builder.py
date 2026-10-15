"""Per-table composition through the public scheduled workflow."""

from dataclasses import replace
import inspect
import json

from examples import ingest_delta_sharing_execution_group_to_bronze as launcher
from enterprise_fabric_framework.control_plane import SqlBronzeControlPlaneManager
from enterprise_fabric_framework.orchestration import BronzeExecutionSettings, build_runtime
from enterprise_fabric_framework.producer.runtime import ProducerRuntime
from enterprise_fabric_framework.producer.writers import BronzeWriterResolver
from enterprise_fabric_framework.producer_api import BronzeRunStatus, ExecutionGroupStatus
from tests.control_plane.test_sql_bronze_manager import _Database
from tests.examples.test_ingest_delta_sharing_execution_group_to_bronze import _custom_dependencies, _run_launcher
from tests.helpers import prepared_execution
from tests.producer.test_runtime import _DataFrame, _Resolvers


class Writers(BronzeWriterResolver):
    def __init__(self, writers):
        self.writers = writers
        self.calls = []

    @property
    def supported_refs(self):
        return frozenset(self.writers)

    def resolve(self, reference):
        self.calls.append(reference)
        return self.writers[reference]


def test_two_tables_receive_distinct_bound_runtimes_and_reuse_configured_readers(monkeypatch):
    database = _Database()
    database.cursor_state = None
    database.configuration_row["watermark_initial_value"] = None
    database.configuration_rows = [database.configuration_row, {
        **database.configuration_row,
        "source_to_bronze_config_id": "producer-102",
        "dataset_id": "products",
        "source_reader_name": "other_reader",
        "source_object_ref": "share.partner.products",
        "bronze_relation_ref": "bronze.products",
        "capture_mode": "WATERMARK",
        "capture_method_ref": "watermark@1",
        "watermark_column": "modified_at",
        "watermark_initial_value": "2026-01-01T00:00:00Z",
        "bronze_representation": "SNAPSHOT",
        "bronze_writer_ref": "delta_snapshot@1",
    }]
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, first = _custom_dependencies(database.plan)
    second = _Resolvers(database.plan, _DataFrame(), [])
    writers = Writers({
        "delta_event_log@1": first.writer.writer,
        "delta_snapshot@1": second.writer.writer,
    })
    dependencies = replace(
        dependencies,
        source_readers={"partner_share": first.source_reader, "other_reader": second.source_reader},
        bronze_writer_resolver=writers,
    )
    built = []

    def tracked_builder(config, dependencies):
        runtime = build_runtime(config, dependencies)
        built.append(runtime)
        return runtime

    monkeypatch.setattr(launcher, "build_runtime", tracked_builder)
    result = _run_launcher(monkeypatch,
        BronzeExecutionSettings(execution_group_id="crm_daily", worker_id="dev"), dependencies, manager,
    )
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert len(built) == 2 and built[0] is not built[1]
    assert built[0]._reader is first.source_reader
    assert built[1]._reader is second.source_reader
    assert built[0]._capture_method.capture_mode.value == "FULL"
    assert built[1]._capture_method.capture_mode.value == "WATERMARK"
    assert built[0]._writer is first.writer.writer
    assert built[1]._writer is second.writer.writer
    assert first.source_reader.read_count == second.source_reader.read_count == 1
    assert len(first.writer.writer.requests) == len(second.writer.writer.requests) == 1
    assert writers.calls == ["delta_event_log@1", "delta_snapshot@1"]
    for runtime in built:
        assert not any(name.endswith("_resolver") for name in vars(runtime)
                       if name != "_commit_evidence_resolver")
    assert not any(name.endswith("_resolver") for name in inspect.signature(ProducerRuntime).parameters
                   if name != "commit_evidence_resolver")


def test_one_builder_failure_does_not_claim_that_table_or_stop_later_tables(monkeypatch):
    database = _Database()
    database.configuration_rows = [{
        **database.configuration_row, "bronze_writer_ref": "missing@1",
    }, {
        **database.configuration_row,
        "source_to_bronze_config_id": "producer-102", "dataset_id": "products",
    }]
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, components = _custom_dependencies(database.plan)
    result = _run_launcher(monkeypatch,
        BronzeExecutionSettings(execution_group_id="crm_daily", worker_id="dev"), dependencies, manager,
    )
    assert result.status is ExecutionGroupStatus.PARTIAL_FAILURE
    assert result.run_results[0].error.code == "UNSUPPORTED_CAPABILITY"
    assert result.run_results[1].status is BronzeRunStatus.SUCCEEDED
    claims = [json.loads(values[0])["source_to_bronze_config_id"]
              for statement, values in database.calls if "DECLARE @required TABLE" in statement]
    assert claims == ["producer-102"]
    assert len(components.writer.writer.requests) == 1


def test_bound_runtime_rejects_different_table_configuration_before_reading():
    database = _Database()
    dependencies, components = _custom_dependencies(database.plan)
    execution = prepared_execution(database.plan)
    runtime = build_runtime(execution.execution_spec, dependencies)
    other = execution.model_copy(update={"execution_spec": execution.execution_spec.model_copy(
        update={"bronze_relation_ref": "bronze.other"},
    )})
    result = runtime.run(
        execution=other, worker_id="dev", source_boundary=database.plan.boundary,
    )
    assert result.error.code == "RUNTIME_CONFIGURATION_MISMATCH"
    assert not components.writer.writer.requests
    assert components.source_reader.read_count == 0
