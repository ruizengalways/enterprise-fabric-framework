"""Public template selection and optional activity routing."""
from itertools import product
from unittest.mock import Mock

import pytest

from enterprise_fabric_framework.producer.contracts import BronzeFeatures
from examples import ingest_postgresql_to_bronze as legacy
from examples.source_to_bronze.postgresql_multi_activity import prepare, run_local
from examples.source_to_bronze.postgresql_single_activity import ingest_postgresql_to_bronze as single


def test_legacy_entry_points_share_the_template():
    assert legacy.ingest_postgresql is single.ingest_postgresql
    assert legacy.main is single.main
    assert legacy.bronze_features is single.bronze_features


def test_split_requires_staging_before_allocation(monkeypatch):
    manager = Mock()
    monkeypatch.setattr(prepare, "control_plane", manager)
    with pytest.raises(ValueError, match="staging_root"):
        prepare.prepare(source_to_bronze_config_ids=["orders"], features=BronzeFeatures())
    manager.assert_not_called()


@pytest.mark.parametrize("schema,dq,recon", tuple(product([True, False], repeat=3)))
def test_local_feature_routing(monkeypatch, schema, dq, recon):
    key = dict(pipeline_run_id="run", source_to_bronze_config_id="orders")
    captured = dict(**key, batch_ref="batch://" + "1"*64)
    monkeypatch.setattr(run_local, "prepare", Mock(return_value={
        "pipeline_run_id": "run",
        "execution_keys": [dict(**key, schema_enabled=schema, data_quality=dq, reconciliation=recon)],
    }))
    calls = []

    def task(name, result):
        def record(**params):
            calls.append((name, params))
            return result
        return record

    steps = [("validate_schema_activity", schema), ("evaluate_quality_activity", dq),
             ("publish_bronze_activity", True), ("reconcile_activity", recon)]
    for name, _ in steps:
        monkeypatch.setattr(run_local, name, task(name, {}))
    monkeypatch.setattr(run_local, "read_source", task("read_source", captured))
    monkeypatch.setattr(run_local, "finalize_table", task("finalize_table", {}))
    monkeypatch.setattr(run_local, "finalize_group", task("finalize_group", {}))
    run_local.run_local(
        mode="in-process", source_to_bronze_config_ids=["orders"],
        features=BronzeFeatures(schema_enabled=schema, data_quality=dq, reconciliation=recon, staging_root="/stage"),
    )
    assert calls == [
        ("read_source", key), *((name, captured) for name, enabled in steps if enabled),
        ("finalize_table", dict(**captured, error=None)), ("finalize_group", {"pipeline_run_id": "run"}),
    ]


def test_split_preflight_failure_skips_all_children(monkeypatch):
    from tests.helpers import execution, group, manager_for
    from enterprise_fabric_framework.producer.readers import JdbcReader

    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False, staging_root="/stage")
    prepared = group(execution("bad", source_reader="missing", features=features),
                     execution("peer", features=features))
    manager = manager_for(prepared)
    bindings = Mock()
    reader = JdbcReader(Mock(), url="jdbc:test", username="test", password="fixture")
    bindings.resolve.side_effect = [LookupError("missing"), reader]
    monkeypatch.setattr(prepare, "control_plane", lambda: manager)
    monkeypatch.setattr(prepare, "postgres_reader", lambda *_: bindings)
    manager.load_table_results.side_effect = lambda _: tuple(
        call.args[0] for call in manager.record_bronze_run_result.call_args_list
    )
    result = prepare.prepare(execution_group_id="daily", features=features)
    assert result["status"] == "PARTIAL_FAILURE" and result["execution_keys"] == []
    assert [call.args[0].status for call in manager.record_bronze_run_result.call_args_list] == ["FAILED", "DEFERRED"]
    manager.start_table.assert_not_called()
    manager.record_execution_group_result.assert_called_once()


@pytest.mark.parametrize("stage", ["schema", "quality", "manifest", "reconciliation", "checkpoint"])
def test_split_finalizer_never_advances_on_failed_or_missing_evidence(monkeypatch, stage):
    from examples.source_to_bronze.postgresql_multi_activity import finalize_table
    from enterprise_fabric_framework.control_plane import CheckpointVersionConflictError
    from enterprise_fabric_framework.producer.contracts import BronzeManifestResult
    from enterprise_fabric_framework.quality import QualityRunResult
    from enterprise_fabric_framework.reconciliation import ReconciliationResult
    from enterprise_fabric_framework.schema import SchemaValidationResult
    from tests.helpers import execution

    table = execution(incremental=True, features=BronzeFeatures(staging_root="/stage"))
    key = dict(pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id="orders")
    batch = "batch://" + "1" * 64
    manager = Mock()
    monkeypatch.setattr(finalize_table, "control_plane", lambda: manager)
    manager.load_prepared_execution.return_value = table
    manager.load_schema_result.return_value = None if stage == "schema" else SchemaValidationResult(
        **key, schema_ref="orders", status="PASSED", actual_columns=(),
    )
    manager.load_quality_result.return_value = QualityRunResult(
        **key, overall_status="FAILED" if stage == "quality" else "PASSED", rule_results=(),
    )
    manager.load_bronze_manifest.return_value = None if stage == "manifest" else BronzeManifestResult(
        **key, bronze_target="bronze.orders", batch_ref=batch, completion_state="COMPLETE", selected_rows=1,
    )
    manager.load_reconciliation_result.return_value = ReconciliationResult(
        **key, status="FAILED" if stage == "reconciliation" else "PASSED", rule_results=(),
    )
    if stage == "checkpoint":
        manager.commit_checkpoint.side_effect = CheckpointVersionConflictError()
        assert finalize_table.finalize_table(**key, batch_ref=batch)["status"] == "FAILED"
        assert manager.record_bronze_run_result.call_args.args[0].error.code == "CHECKPOINT_VERSION_CONFLICT"
    else:
        with pytest.raises(RuntimeError):
            finalize_table.finalize_table(**key, batch_ref=batch)
        manager.commit_checkpoint.assert_not_called()
        manager.record_bronze_run_result.assert_not_called()


@pytest.mark.parametrize("mode", ["in-process", "subprocess"])
def test_empty_selection_rejected_before_dispatch(monkeypatch, mode):
    dispatch = Mock(side_effect=AssertionError("invalid selection reached a child"))
    monkeypatch.setattr(run_local, "_child", dispatch)
    with pytest.raises(ValueError, match="nonempty"):
        run_local.run_local(mode=mode, execution_group_id="daily", source_to_bronze_config_ids=[],
                            features=BronzeFeatures(staging_root="/stage"))
    dispatch.assert_not_called()


@pytest.mark.parametrize("case", ["success", "wrong_batch", "conflict"])
def test_unconfirmed_manifest_only_preserves_matching_error_evidence(monkeypatch, case):
    from examples.source_to_bronze.postgresql_multi_activity import finalize_table
    from enterprise_fabric_framework.producer.contracts import BronzeManifestResult, BronzeRunError
    from tests.helpers import execution

    table = execution(incremental=True)
    key = dict(pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id="orders",
               batch_ref="batch://" + "1" * 64)
    manifest = BronzeManifestResult(**key, bronze_target=table.execution_spec.bronze_target,
                                    completion_state="COMPLETE", published_rows=2)
    manager = Mock()
    monkeypatch.setattr(finalize_table, "control_plane", lambda: manager)
    manager.load_prepared_execution.return_value = table
    manager.load_bronze_manifest.return_value = (
        manifest.model_copy(update={"published_rows": 1}) if case == "conflict" else None
    )
    if case == "wrong_batch":
        manifest = manifest.model_copy(update={"batch_ref": "batch://" + "2" * 64})
    error = None if case == "success" else BronzeRunError(code="RECORD_MANIFEST_FAILED", stage="RECORD_MANIFEST")
    with pytest.raises(ValueError, match="Unconfirmed manifest"):
        finalize_table.finalize_table(**key, error=error, unconfirmed_manifest=manifest)
    manager.commit_checkpoint.assert_not_called()
    manager.record_bronze_run_result.assert_not_called()
