"""Public Bronze entry points must persist the same evidence in the same order."""

from unittest.mock import Mock, patch

import pytest

from examples.source_to_bronze.postgresql_single_activity import ingest_postgresql_to_bronze as launcher
from enterprise_fabric_framework.orchestration import bronze
from enterprise_fabric_framework.producer.contracts import BronzeFeatures, SourceReadConfig
from enterprise_fabric_framework.producer.readers import JdbcReader
from enterprise_fabric_framework.producer.writers import BronzeWriter
from enterprise_fabric_framework.quality import QualityEvaluation, QualityRunResult
from enterprise_fabric_framework.reconciliation import ReconciliationResult
from enterprise_fabric_framework.schema import SchemaValidationResult
from tests.orchestration.test_configuration_preflight import (
    configure_group,
    postgres_execution,
)


@pytest.fixture(params=["postgres", "group"])
def run_tables(request, postgres_launcher):
    manager, _, spark = postgres_launcher
    reader = JdbcReader(spark, url="jdbc:test", username="test", password="fixture")

    def run(*executions):
        configure_group(manager, *executions)
        if request.param == "postgres":
            return launcher.main()
        return bronze.run_bronze_group(
            manager, manager.prepare_execution.return_value, resolve_reader=lambda name: reader,
        )

    return run


@pytest.mark.parametrize("failure", [
    None, "schema_block", "dq_block", "recon_block",
    "record_schema_result", "record_quality_result", "record_bronze_manifest_result",
    "record_reconciliation_result", "commit_checkpoint",
])
def test_evidence_order_and_stop_points(postgres_launcher, run_tables, failure, caplog):
    caplog.set_level("INFO", logger=bronze.LOGGER.name)
    manager, _, _ = postgres_launcher
    execution = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        quality_rules=[dict(rule_id="key", capability_ref="not_null@1", rule_order=0, column_names=["id"])],
        initial_value="2025-01-01T00:00:00Z",
    )
    frame = Mock()
    frame.persist.return_value = frame
    schema = SchemaValidationResult(
        pipeline_run_id="run-1", schema_ref="orders", actual_columns=(),
        status="FAILED" if failure == "schema_block" else "PASSED",
    )
    quality = QualityEvaluation(
        valid_dataframe=frame, quarantine_dataframe=None,
        result=QualityRunResult(
            pipeline_run_id="run-1", overall_status="FAILED" if failure == "dq_block" else "PASSED",
            rule_results=(dict(rule_id="key", status="FAILED" if failure == "dq_block" else "PASSED",
                               passed_rows=2 if failure == "dq_block" else 3, failed_rows=int(failure == "dq_block")),),
            evaluated_rows=3, accepted_rows=2 if failure == "dq_block" else 3,
        ),
    )
    order = [
        "record_schema_result", "record_quality_result", "append", "record_bronze_manifest_result",
        "reconcile", "record_reconciliation_result", "commit_checkpoint",
    ]
    if failure in order:
        getattr(manager, failure).side_effect = RuntimeError("SQL unavailable")
    with (
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(bronze.SparkSchemaValidator, "validate", return_value=schema),
        patch.object(bronze.DefaultQualityEvaluatorResolver, "resolve") as dq,
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
        patch.object(bronze.DefaultReconciliationEvaluatorResolver, "resolve") as recon,
    ):
        dq.return_value.evaluate.return_value = quality
        recon.return_value.evaluate.return_value = ReconciliationResult(
            pipeline_run_id="run-1", status="FAILED" if failure == "recon_block" else "PASSED",
            passed=failure != "recon_block", rule_results=(),
        )
        manager.attach_mock(recon.return_value.evaluate, "reconcile")
        manager.attach_mock(writer.return_value.write, "append")
        result, = run_tables(execution).run_results
    stop = {
        "schema_block": "record_schema_result", "dq_block": "record_quality_result",
        "recon_block": "record_reconciliation_result",
    }.get(failure, failure)
    expected = order[:order.index(stop) + 1] if stop else order
    assert [c[0] for c in manager.mock_calls if c[0] in order] == expected
    assert (result.manifest is not None) == ("append" in expected)
    if "record_quality_result" in expected:
        assert result.source_read.selected_rows == 3
    assert result.status == ("FAILED" if failure else "SUCCEEDED")
    manager.record_bronze_run_result.assert_called_once_with(result)
    frame.unpersist.assert_called_once()
    if failure:
        assert f"stage={result.error.stage} status=FAILED code={result.error.code}" in caplog.text
        assert "SQL unavailable" not in caplog.text
    if failure in ("schema_block", "dq_block", "recon_block"):
        blocked = caplog.text.index(f"stage={result.error.stage} status=BLOCKED")
        evidence = caplog.text.index(f"stage={stop.upper()} status=SUCCEEDED")
        failed = caplog.text.index(f"stage={result.error.stage} status=FAILED")
        assert blocked < evidence < failed


@pytest.mark.parametrize("status,enabled,expected", [
    ("FAILED", True, "FAILED"),
    ("SKIPPED", True, "FAILED"),
    ("WARNING", True, "SUCCEEDED_WITH_WARNINGS"),
    ("PASSED", True, "SUCCEEDED"),
    ("SKIPPED", False, "SUCCEEDED"),
])
def test_reconciliation_commit_gate(postgres_launcher, run_tables, status, enabled, expected):
    manager, _, _ = postgres_launcher
    execution = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=enabled),
    )
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 1
    with (
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
        patch.object(bronze.DefaultReconciliationEvaluatorResolver, "resolve") as resolver,
    ):
        # A plugin can bypass normal construction with an unchecked copy.
        result = ReconciliationResult(
            pipeline_run_id="run-1", status=status, passed=status != "FAILED", rule_results=(),
        )
        resolver.return_value.evaluate.return_value = result.model_copy(update={"passed": True})
        outcome = run_tables(execution)
    table, = outcome.run_results
    assert table.manifest.completion_state == "COMPLETE"
    if enabled:
        resolver.return_value.evaluate.assert_called_once_with(
            run_id=execution.pipeline_run_id, input_rows=1, output_rows=1, rejected_rows=0,
        )
    else:
        resolver.assert_not_called()
    manager.record_bronze_manifest_result.assert_called_once()
    assert table.status == expected
    if expected == "FAILED":
        assert outcome.status == "PARTIAL_FAILURE"
        assert table.error.stage == "RECONCILE"
        manager.commit_checkpoint.assert_not_called()
    else:
        assert outcome.status == expected
        assert table.reconciliation.status == status
        manager.commit_checkpoint.assert_called_once()


def test_invalid_writer_blocks_whole_group(postgres_launcher, run_tables):
    manager, _, _ = postgres_launcher
    outcome = run_tables(postgres_execution("bad", bronze_writer="missing@1"), postgres_execution("ok"))
    assert [r.status for r in outcome.run_results] == ["FAILED", "DEFERRED"]
    manager.start_table.assert_not_called()


def test_bound_components_reject_another_spec_before_start(postgres_launcher):
    manager, _, spark = postgres_launcher
    configure_group(manager, postgres_execution("orders"))
    reader = JdbcReader(spark, url="jdbc:test", username="test", password="fixture")
    components, _ = bronze.preflight_bronze_group(
        manager.prepare_execution.return_value, resolve_reader=lambda name: reader,
    )
    other = postgres_execution("orders", bronze_target="bronze.other")
    with pytest.raises(ValueError, match="configuration"):
        bronze.run_bronze_table(manager, other, components["orders"])
    manager.start_table.assert_not_called()


def test_table_failure_does_not_block_peer(postgres_launcher, run_tables):
    manager, _, _ = postgres_launcher
    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)
    first = postgres_execution("first", features=features)
    second = postgres_execution("second", features=features, bronze_writer="delta_snapshot@1")
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 2
    with (
        patch.object(JdbcReader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as resolve,
    ):
        writers = [Mock(), Mock()]
        resolve.side_effect = writers
        writers[0].write.side_effect = RuntimeError("write failed")
        outcome = run_tables(first, second)
    assert outcome.status == "PARTIAL_FAILURE"
    assert [r.status for r in outcome.run_results] == ["FAILED", "SUCCEEDED"]
    assert writers[1].write.call_args.kwargs["target_table"] == "bronze.second"
    assert manager.record_bronze_run_result.call_count == 2


@pytest.mark.parametrize("schema_enabled", [True, False])
@pytest.mark.parametrize("dq_enabled", [True, False])
@pytest.mark.parametrize("recon_enabled", [True, False])
@pytest.mark.parametrize("staging", [True, False])
def test_pipeline_switches(
    postgres_launcher, monkeypatch, schema_enabled, dq_enabled, recon_enabled, staging,
):
    from examples import run_postgresql_pipeline as parent

    manager, _, _ = postgres_launcher
    monkeypatch.setattr(parent, "load_environment", Mock())
    monkeypatch.setattr(parent, "os", launcher.os)
    for name in ("ENABLE_SCHEMA", "ENABLE_DATA_QUALITY", "ENABLE_RECONCILIATION", "ENABLE_STAGING"):
        monkeypatch.setitem(launcher.os.environ, name, "true")
    root = "Files/_staging/source_to_bronze"
    features = BronzeFeatures(
        schema_enabled=schema_enabled, data_quality=dq_enabled, reconciliation=recon_enabled,
        staging_root=root if staging else None,
    )
    configure_group(manager, postgres_execution(
        "orders", features=features, read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2000-01-01T00:00:00Z",
    ))
    source, staged = Mock(), Mock()
    frame = staged if staging else source
    frame.persist.return_value = frame
    frame.count.return_value = 2
    spark = source.sparkSession
    spark.sql.return_value.first.return_value = Mock(version=0, userMetadata="batch://" + "a"*64)
    read = spark.read.format.return_value
    read.option.return_value.load.return_value = staged
    with (
        patch.object(JdbcReader, "read_watermark", return_value=source),
        patch.object(bronze, "SparkSchemaValidator") as schema,
        patch.object(bronze.DefaultQualityEvaluatorResolver, "resolve") as dq,
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
        patch.object(bronze.DefaultReconciliationEvaluatorResolver, "resolve") as recon,
    ):
        schema.return_value.validate.return_value = SchemaValidationResult(
            pipeline_run_id="run-1", schema_ref="orders", actual_columns=(), status="PASSED",
        )
        dq.return_value.evaluate.return_value = QualityEvaluation(
            valid_dataframe=frame, quarantine_dataframe=None,
            result=QualityRunResult(
                pipeline_run_id="run-1", overall_status="PASSED", rule_results=(),
                evaluated_rows=2, accepted_rows=2,
            ),
        )
        recon.return_value.evaluate.return_value = ReconciliationResult(
            pipeline_run_id="run-1", status="PASSED", passed=True, rule_results=(),
        )
        result, = parent.run_pipeline(
            parent.PipelineRequest(run_mode="bronze_only", bronze_config_ids=("orders",)),
            enable_schema=str(schema_enabled), enable_dq=dq_enabled, enable_reconciliation=str(recon_enabled),
            enable_staging=str(staging), staging_root=root if staging else "ignored?sig=secret",
        ).bronze.run_results
    assert result.status == "SUCCEEDED", result.to_json()
    assert manager.load_configurations.call_args.kwargs["features"] == features
    assert schema.called == schema.return_value.validate.called == schema_enabled
    assert manager.record_schema_result.called == schema_enabled
    assert dq.called == dq.return_value.evaluate.called == dq_enabled
    assert manager.record_quality_result.called == dq_enabled
    assert recon.called == recon.return_value.evaluate.called == recon_enabled
    assert result.reconciliation.status == ("PASSED" if recon_enabled else "SKIPPED")
    manager.record_reconciliation_result.assert_called_once()
    manager.commit_checkpoint.assert_called_once()
    evidence = manager.record_captured_batch.call_args.kwargs
    if staging:
        path = root + "/orders/run-1/"
        source.write.format.return_value.mode.assert_called_once_with("errorifexists")
        read.option.assert_called_once_with("versionAsOf", 0)
        read.option.return_value.load.assert_called_once_with(path)
        assert evidence["staging_path"] == path and evidence["staging_delta_version"] == 0
        source.persist.assert_not_called()
    else:
        assert not source.write.mock_calls and not spark.read.mock_calls
        assert all("delta.`" not in query.args[0] for query in spark.sql.call_args_list)
        assert evidence["staging_path"] is None and evidence["staging_delta_version"] is None
    frame.persist.assert_called_once()


@pytest.mark.parametrize("failure", ["write", "version", "read"])
def test_unverified_staging_blocks_capture(postgres_launcher, run_tables, failure, caplog):
    manager, _, _ = postgres_launcher
    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False, staging_root="/tmp/test")
    execution = postgres_execution(
        "orders", features=features, read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2000-01-01T00:00:00Z",
    )
    frame = Mock()
    spark = frame.sparkSession
    spark.sql.return_value.first.return_value = Mock(
        version=0, userMetadata="wrong" if failure == "version" else "batch://" + "a"*64,
    )
    if failure == "write":
        frame.write.format.return_value.mode.return_value.option.return_value.save.side_effect = RuntimeError("secret")
    if failure == "read":
        spark.read.format.return_value.option.return_value.load.side_effect = RuntimeError("secret")
    with (
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        result, = run_tables(execution).run_results
    assert result.error.stage == "STAGING" and not result.error.retryable
    assert "status=FAILED path=/tmp/test/orders/run-1/" in caplog.text and "secret" not in caplog.text
    manager.record_captured_batch.assert_not_called()
    writer.return_value.write.assert_not_called()
    manager.commit_checkpoint.assert_not_called()


def test_audit_trail_uses_existing_counts_and_skips_disabled_steps(postgres_launcher, run_tables, caplog):
    import re

    caplog.set_level("INFO")
    manager, _, _ = postgres_launcher
    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 0
    with (
        patch.object(JdbcReader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
    ):
        outcome = run_tables(postgres_execution("orders", features=features))
    assert outcome.status == "SUCCEEDED"
    frame.count.assert_called_once()
    events = [r.getMessage() for r in caplog.records if "stage=" in r.getMessage()]
    assert all(re.search(r"utc=\S+Z run=(?:run-1|-) .*elapsed_ms=\d+", line) for line in events)
    for stage in ("PREFLIGHT", "START_TABLE", "PLAN_READ", "PIN_READ_PLAN", "READ_SOURCE", "RECORD_CAPTURED_BATCH",
                  "PREPARE_BATCH", "COUNT_SOURCE_ROWS", "PUBLISH_BRONZE", "RECORD_MANIFEST",
                  "RECORD_RECONCILIATION_RESULT", "RECORD_TABLE_RESULT", "RECORD_GROUP_RESULT"):
        assert [line.split("status=")[1].split()[0] for line in events if f"stage={stage} " in line] == [
            "STARTED", "SUCCEEDED",
        ]
    for stage in ("FETCH_CHECKPOINT", "STAGING", "VALIDATE_SCHEMA", "EVALUATE_QUALITY", "RECONCILE", "COMMIT_CHECKPOINT"):
        assert any(f"stage={stage} status=SKIPPED reason=" in line for line in events)
    assert any("stage=PUBLISH_BRONZE status=SUCCEEDED" in line and "published_rows=0" in line
               and "batch=batch://" in line for line in events)
    assert "outcome=SUCCEEDED" in events[-1]


@pytest.mark.parametrize("failure,stage", [
    ("record_bronze_run_result", "RECORD_TABLE_RESULT"),
    ("record_execution_group_result", "RECORD_GROUP_RESULT"),
])
def test_finalization_errors_log_stage_without_private_details(postgres_launcher, run_tables, caplog, failure, stage):
    manager, _, _ = postgres_launcher
    getattr(manager, failure).side_effect = RuntimeError("token=secret-value")
    with pytest.raises(RuntimeError, match="secret-value"):
        run_tables(postgres_execution("orders", bronze_writer="missing@1"))
    assert f"stage={stage} status=FAILED" in caplog.text
    assert "error_type=RuntimeError" in caplog.text
    assert "secret-value" not in caplog.text


@pytest.mark.parametrize("sharing", [True, False])
@pytest.mark.parametrize("incremental", [True, False])
@pytest.mark.parametrize("count", [0, 7])
def test_managed_physical_override_preserves_source_count(postgres_launcher, sharing, incremental, count):
    from enterprise_fabric_framework.producer.readers import DeltaSharingReader, SourceReadEvidence, SourceReadResult

    manager, _, spark = postgres_launcher
    frame = Mock()
    frame.persist.return_value = frame

    class CountedReader(DeltaSharingReader if sharing else JdbcReader):
        def _source_version(self, table_name):
            return 17 if sharing else None

        def read(self, mode, **args):
            raise AssertionError("standalone dispatch reached by managed workflow")

        def read_full(self, table_name, *, version=None):
            assert version == (17 if sharing else None)
            return SourceReadResult(frame, SourceReadEvidence("FULL", {}, count))

        def read_watermark(self, table_name, *, watermark_column, lower_bound, upper_bound, version=None):
            assert version == (17 if sharing else None)
            assert lower_bound < upper_bound
            return SourceReadResult(frame, SourceReadEvidence("WATERMARK", {}, count))

    reader = (CountedReader(spark, profile_path="/fixture") if sharing else
              CountedReader(spark, url="jdbc:fixture", username="test", password="fixture"))
    options = dict(read_mode="INCREMENTAL", cursor_column="modified_at",
                   initial_value="2000-01-01T00:00:00Z") if incremental else {}
    configure_group(manager, postgres_execution(
        "orders", source_ref="share.crm.orders" if sharing else "crm.orders",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False), **options,
    ))
    with patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer:
        result, = bronze.run_bronze_group(
            manager, manager.prepare_execution.return_value, resolve_reader=lambda name: reader,
        ).run_results
    assert result.status == "SUCCEEDED", result.to_json()
    assert result.source_read.selected_rows == result.manifest.published_rows == count
    assert writer.return_value.write.call_args.args[0] is frame
    frame.count.assert_not_called()


@pytest.mark.parametrize("count", [None, 0, 5])
def test_last_known_count_on_failure(postgres_launcher, run_tables, count):
    frame = Mock()
    frame.persist.return_value = frame
    if count is None:
        frame.count.side_effect = RuntimeError("count failed")
    else:
        frame.count.return_value = count
    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)
    with (
        patch.object(JdbcReader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        writer.return_value.write.side_effect = RuntimeError("append failed")
        result, = run_tables(postgres_execution("orders", features=features)).run_results
    assert result.error.stage == ("COUNT_SOURCE_ROWS" if count is None else "PUBLISH_BRONZE")
    assert result.source_read.selected_rows == count
    frame.count.assert_called_once()


@pytest.mark.parametrize("enabled", [True, False])
def test_bind_bronze_table_from_serialized_execution(postgres_launcher, enabled):
    manager, _, spark = postgres_launcher
    original = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=enabled, data_quality=enabled, reconciliation=enabled),
    )
    restored = type(original).from_json(original.to_json())
    reader = JdbcReader(spark, url="jdbc:test", username="test", password="fixture")
    resolve = Mock(return_value=reader)
    evidence = Mock()
    with patch.object(reader, "snapshot") as snapshot:
        bound = bronze.bind_bronze_table(
            restored, resolve_reader=resolve, commit_evidence_resolver=evidence,
        )
    resolve.assert_called_once_with(original.execution_spec.source_reader)
    snapshot.assert_not_called()
    manager.start_table.assert_not_called()
    assert bound.reader is reader and bound.requires_checkpoint
    assert bound.commit_evidence_resolver is evidence
    assert (bound.schema_validator is not None) == enabled
    assert (bound.quality_evaluator is not None) == enabled
    assert (bound.reconciliation_evaluator is not None) == enabled
    bound.validate_execution(original)
    bound.source_config.reader_options["cursor_column"] = "other"
    with pytest.raises(ValueError, match="different execution or configuration"):
        bound.validate_execution(original)


def test_child_binding_failure_matches_group_preflight(postgres_launcher, caplog):
    manager, _, spark = postgres_launcher
    table = postgres_execution("orders")
    configure_group(manager, table)
    group = manager.prepare_execution.return_value
    parent_reader = JdbcReader(spark, url="jdbc:test", username="test", password="fixture")
    _, failures = bronze.preflight_bronze_group(group, resolve_reader=lambda _: parent_reader)
    assert not failures

    resolve = Mock(side_effect=ValueError("private-connection"))
    with pytest.raises(bronze.ProducerRuntimeError) as error:
        bronze.bind_bronze_table(table, resolve_reader=resolve)
    _, failures = bronze.preflight_bronze_group(group, resolve_reader=resolve)
    assert error.value.as_contract() == failures["orders"]
    assert error.value.code == "INVALID_SOURCE_PARAMETERS"
    assert "private-connection" not in caplog.text
    manager.start_table.assert_not_called()


def test_staging_unsafe_id_uses_same_path_for_capture_and_recovery(postgres_launcher, run_tables):
    from hashlib import sha256

    from enterprise_fabric_framework.producer.staging import read_staged_batch

    manager, _, _ = postgres_launcher
    config_id = "../订单"
    execution = postgres_execution(
        config_id, source_ref="public.orders", bronze_target="bronze.orders",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False, staging_root="/stage"),
    )
    frame = Mock()
    spark = frame.sparkSession
    ref = "batch://" + "a" * 64
    commit = Mock(version=0, userMetadata=ref)
    spark.sql.return_value.first.return_value = commit
    spark.sql.return_value.where.return_value.first.return_value = commit
    staged = spark.read.format.return_value.option.return_value.load.return_value
    staged.persist.return_value = staged
    staged.count.return_value = 1
    with (
        patch.object(JdbcReader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
    ):
        result, = run_tables(execution).run_results
    assert result.status == "SUCCEEDED", result.to_json()
    path = f"/stage/~{sha256(config_id.encode()).hexdigest()}/run-1/"
    assert manager.record_captured_batch.call_args.kwargs["staging_path"] == path
    assert read_staged_batch(
        spark, execution, batch_ref=ref, staging_path=path, staging_delta_version=0,
    ) is staged
    frame.write.format.return_value.mode.return_value.option.return_value.save.assert_called_once_with(path)


def test_custom_writer_receives_frame_and_named_options_once(postgres_launcher, run_tables):
    manager, _, _ = postgres_launcher
    manager.build_commit_metadata.return_value = "opaque marker"
    table = postgres_execution(
        "orders", features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 2
    append = Mock()

    class CustomWriter(BronzeWriter):
        def write(self, df, *, target_table, user_metadata=None):
            append(df, target_table, user_metadata)

    with (
        patch.object(JdbcReader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve", return_value=CustomWriter()),
    ):
        result, = run_tables(table).run_results
    assert result.status == "SUCCEEDED", result.to_json()
    append.assert_called_once_with(frame, "bronze.orders", "opaque marker")
    manager.record_bronze_manifest_result.assert_called_once_with(table, result.manifest)


def test_reader_reuses_only_the_validated_source_config(run_tables):
    execution = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 1
    with (
        patch.object(JdbcReader, "validate_config", autospec=True, side_effect=JdbcReader.validate_config) as validate,
        patch.object(JdbcReader, "plan_read", autospec=True, side_effect=JdbcReader.plan_read) as plan,
        patch.object(JdbcReader, "read_batch", autospec=True, side_effect=JdbcReader.read_batch) as read,
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
    ):
        result, = run_tables(execution).run_results
    assert result.status == "SUCCEEDED", result.to_json()
    source = validate.call_args.args[1]
    assert type(source) is SourceReadConfig
    assert source.reader_options is not execution.execution_spec.reader_options
    assert plan.call_args.args[1] is source
    assert read.call_args.args[1] is source


def test_binding_rejects_reader_option_changes():
    execution = postgres_execution("orders", reader_options={"nested": {"limit": 1}})

    def change_options(config, *, schema_policy):
        config.reader_options["nested"]["limit"] = True
        return False

    reader = Mock()
    reader.validate_config.side_effect = change_options
    with pytest.raises(bronze.ProducerRuntimeError) as error:
        bronze.bind_bronze_table(execution, resolve_reader=lambda _: reader)
    assert error.value.code == "INVALID_SOURCE_PARAMETERS"
    assert type(execution.execution_spec.reader_options["nested"]["limit"]) is int


@pytest.mark.parametrize("stage", ["PLAN_READ", "READ_SOURCE"])
def test_reader_cannot_change_validated_options_during_capture(postgres_launcher, run_tables, stage):
    manager, _, _ = postgres_launcher
    execution = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    method = "plan_read" if stage == "PLAN_READ" else "read_batch"
    original = getattr(JdbcReader, method)

    def mutate(reader, config, **kwargs):
        result = original(reader, config, **kwargs)
        config.reader_options["cursor_column"] = "other"
        return result

    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 1
    with (
        patch.object(JdbcReader, method, mutate),
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        result, = run_tables(execution).run_results
    assert result.status == "FAILED" and result.error.stage == stage
    if stage == "PLAN_READ":
        manager.pin_read_plan.assert_not_called()
    manager.record_captured_batch.assert_not_called()
    writer.return_value.write.assert_not_called()
    manager.commit_checkpoint.assert_not_called()


@pytest.mark.parametrize("evidence", ["failed", "missing", "duplicate", "wrong_rule"])
def test_inconsistent_rule_evidence_blocks_checkpoint(postgres_launcher, run_tables, evidence):
    from enterprise_fabric_framework.reconciliation import ReconciliationRuleResult
    from tests.helpers import spark_frame

    manager, _, _ = postgres_launcher
    table = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=False, data_quality=False),
        reconciliation_rules=[dict(rule_id="balance", capability_ref="row_count_balance@1", rule_order=0)],
    )
    rule = ReconciliationRuleResult(
        rule_id="wrong" if evidence == "wrong_rule" else "balance", passed=evidence != "failed",
    )
    result = ReconciliationResult(pipeline_run_id="run-1", status="PASSED", rule_results=())
    details = {"missing": (), "duplicate": (rule, rule)}.get(evidence, (rule,))
    with (
        patch.object(JdbcReader, "read_watermark", return_value=spark_frame()),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve"),
        patch.object(bronze.DefaultReconciliationEvaluatorResolver, "resolve") as resolver,
    ):
        resolver.return_value.evaluate.return_value = result.model_copy(update={"rule_results": details})
        outcome, = run_tables(table).run_results
    assert outcome.status == "FAILED" and outcome.error.stage == "RECONCILE"
    assert outcome.manifest.completion_state == "COMPLETE"
    manager.commit_checkpoint.assert_not_called()
    manager.record_reconciliation_result.assert_not_called()


@pytest.mark.parametrize("confirmed", [True, False, None])
def test_checkpoint_confirmation_after_connection_error(postgres_launcher, run_tables, confirmed):
    from tests.helpers import spark_frame

    manager, _, _ = postgres_launcher
    table = postgres_execution(
        "orders", read_mode="INCREMENTAL", cursor_column="modified_at",
        initial_value="2025-01-01T00:00:00Z",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    manager.commit_checkpoint.side_effect = ConnectionError("lost response")
    if confirmed is None:
        manager.checkpoint_committed.side_effect = ConnectionError("still unavailable")
    else:
        manager.checkpoint_committed.return_value = confirmed
    with (
        patch.object(JdbcReader, "read_watermark", return_value=spark_frame()),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writers,
    ):
        if confirmed is None:
            with pytest.raises(bronze.CheckpointOutcomeUnknownError):
                run_tables(table)
            manager.record_bronze_run_result.assert_not_called()
            manager.record_execution_group_result.assert_not_called()
        else:
            result, = run_tables(table).run_results
            assert result.status == ("SUCCEEDED" if confirmed else "FAILED")
            assert result.manifest.completion_state == "COMPLETE"
    writers.return_value.write.assert_called_once()
    manager.commit_checkpoint.assert_called_once()
    manager.checkpoint_committed.assert_called_once_with(**manager.commit_checkpoint.call_args.kwargs)
