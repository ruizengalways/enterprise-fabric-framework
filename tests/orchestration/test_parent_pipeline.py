"""Exercise the operator entry point and the hand-off to Silver preparation."""

import json
from unittest.mock import Mock

import pytest

from examples import run_postgresql_pipeline as entry
from enterprise_fabric_framework.consumer.delivery import PreparedSilverExecutionGroup
from enterprise_fabric_framework.orchestration.parent import PipelineRequest
from enterprise_fabric_framework.producer.contracts import BronzeFeatures, ExecutionGroupResult, ProducerRunResult


@pytest.mark.parametrize("mode", ["all", "bronze_only", "silver_only"])
def test_parent_routes_only_selected_children_and_uses_exact_upstream(monkeypatch, mode):
    bronze = Mock(return_value=ExecutionGroupResult(
        pipeline_run_id="fresh-bronze", status="SUCCEEDED", run_results=(
            ProducerRunResult(pipeline_run_id="fresh-bronze", source_to_bronze_config_id="orders",
                              status="SUCCEEDED"),
        ),
    ))
    silver = Mock()
    silver.prepare_execution.return_value = PreparedSilverExecutionGroup(
        pipeline_run_id="silver", executions=(),
    )
    monkeypatch.setattr(entry, "ingest_postgresql", bronze)
    monkeypatch.setattr(entry.SilverControlPlaneManager, "from_connection_string", lambda *_: silver)
    request = PipelineRequest(
        run_mode=mode,
        bronze_config_ids=("orders",) if mode != "silver_only" else None,
        silver_config_ids=("orders_v2",) if mode != "bronze_only" else None,
        upstream_bronze_run_id="existing-bronze" if mode == "silver_only" else None,
    )
    outcome = entry.run_pipeline(request)
    summary = json.loads(outcome.summary_json())
    assert "schema_version" not in request.model_dump()
    assert "schema_version" not in summary
    assert json.loads(outcome.to_json())["schema_version"] == 1
    assert summary["silver_preparation"] == outcome.model_dump(mode="json")["silver_preparation"]
    assert (summary["bronze"] is None) == (mode == "silver_only")
    if mode != "silver_only":
        bronze.assert_called_once_with(execution_group_id=None, source_to_bronze_config_ids=("orders",),
                                       features=BronzeFeatures())
        assert outcome.bronze == bronze.return_value
    else:
        bronze.assert_not_called()
    if mode != "bronze_only":
        silver.prepare_execution.assert_called_once_with(
            execution_group_id=None, bronze_to_silver_config_ids=("orders_v2",),
            upstream_bronze_run_id="existing-bronze" if mode == "silver_only" else "fresh-bronze",
        )
        assert outcome.silver_preparation == silver.prepare_execution.return_value
    else:
        silver.prepare_execution.assert_not_called()


def test_full_parent_result_rejects_unknown_versions():
    with pytest.raises(ValueError, match="schema_version"):
        entry.PipelineResult.from_json('{"schema_version":2}')


@pytest.mark.parametrize("params", [
    {"run_mode": "all", "bronze_config_ids": ["orders"]},
    {"run_mode": "bronze_only", "bronze_config_ids": []},
    {"run_mode": "silver_only", "silver_config_ids": ["orders", "orders"]},
    {"run_mode": "all", "execution_group_id": "crm", "upstream_bronze_run_id": "old"},
])
def test_invalid_scope_rejected_before_work(params):
    with pytest.raises(ValueError):
        PipelineRequest.model_validate(params)


def test_explicit_group_supplies_scope_for_both_layers():
    request = PipelineRequest(run_mode="all", execution_group_id="daily", bronze_config_ids=["orders"])
    assert request.execution_group_id == "daily"
    assert request.silver_config_ids is None


def test_job_arguments_disable_modules_and_preserve_exact_ids(monkeypatch):
    import sys
    from enterprise_fabric_framework.orchestration.parent import PipelineResult

    for key in ("EFB_ENV_FILE", "EXECUTION_GROUP_ID", "UPSTREAM_BRONZE_RUN_ID",
                "SOURCE_TO_BRONZE_CONFIG_IDS", "BRONZE_TO_SILVER_CONFIG_IDS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(entry, "load_environment", Mock())
    run = Mock(return_value=PipelineResult())
    monkeypatch.setattr(entry, "run_pipeline", run)
    monkeypatch.setattr(sys, "argv", [
        "job.py", "--run-mode", "all", "--bronze-config-ids", '["pg_orders"]',
        "--staging", "--staging-root", "/tmp/stage",
        "--silver-config-ids", '["orders_v2"]', "--no-schema", "--data-quality", "--no-reconciliation",
    ])
    entry.cli()
    request, = run.call_args.args
    assert request.bronze_config_ids == ("pg_orders",)
    assert request.silver_config_ids == ("orders_v2",)
    assert run.call_args.kwargs == {
        "enable_schema": False, "enable_dq": True, "enable_reconciliation": False,
        "enable_staging": True, "staging_root": "/tmp/stage",
    }


@pytest.mark.parametrize("options", [
    {"enable_staging": True}, {"enable_staging": "yes"}, {"enable_dq": 0}, {"enable_schema": "off"},
    {"enable_staging": True, "staging_root": "Files/stage?sig=secret"},
    {"enable_staging": True, "staging_root": "abfss://user:secret@store/path"},
    {"enable_staging": True, "staging_root": "/tmp/../stage"},
])
def test_invalid_pipeline_switches_stop_before_bronze(monkeypatch, options):
    monkeypatch.setattr(entry, "load_environment", Mock())
    monkeypatch.delenv("STAGING_ROOT", raising=False)
    bronze = Mock()
    monkeypatch.setattr(entry, "ingest_postgresql", bronze)
    with pytest.raises(ValueError) as error:
        entry.run_pipeline(PipelineRequest(run_mode="bronze_only", execution_group_id="daily"), **options)
    assert "secret" not in str(error.value)
    bronze.assert_not_called()


@pytest.mark.parametrize("summary", [False, True])
def test_parent_output_preserves_failure_exit_and_execution_keys(monkeypatch, capsys, summary):
    import sys

    from enterprise_fabric_framework.orchestration.parent import PipelineResult
    from enterprise_fabric_framework.producer.contracts import BronzeRunError

    failed = ProducerRunResult(
        pipeline_run_id="run", source_to_bronze_config_id="orders", status="FAILED",
        error=BronzeRunError(code="READ_FAILED", stage="READ_SOURCE", evidence_ref="audit://private"),
        evidence_refs=("audit://details",),
    )
    group = ExecutionGroupResult(pipeline_run_id="run", status="PARTIAL_FAILURE", run_results=(failed,))
    monkeypatch.setattr(entry, "ingest_postgresql", Mock(return_value=group))
    monkeypatch.setattr(entry, "load_environment", Mock())
    monkeypatch.setattr(entry, "os", Mock(environ={}))
    args = ["job.py", "--bronze-config-ids", '["orders"]']
    monkeypatch.setattr(sys, "argv", args + (["--summary"] if summary else []))
    with pytest.raises(SystemExit) as exit_info:
        entry.cli()
    assert exit_info.value.code == 1
    output = capsys.readouterr().out.strip()
    if summary:
        assert json.loads(output)["bronze"] == {
            "pipeline_run_id": "run", "status": "PARTIAL_FAILURE",
            "tables": [{"source_to_bronze_config_id": "orders", "status": "FAILED",
                        "error": {"code": "READ_FAILED", "stage": "READ_SOURCE", "retryable": False}}],
        }
        assert "audit://" not in output
    else:
        assert PipelineResult.from_json(output).bronze == group
