"""Exercise packaged and deployment-specific SQL against a freshly initialized development control database."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
import os
import shutil
from threading import Barrier
from uuid import uuid4

import pytest

from enterprise_fabric_framework.control_plane import (
    BronzeTableAlreadyStartedError,
    CheckpointVersionConflictError,
    LocalDevSqlBronzeControlPlaneManager,
    SqlCommand,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.orchestration.bronze import finalize_bronze_group, run_bronze_group
from enterprise_fabric_framework.orchestration.parent import PipelineResult
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    BronzeManifestResult,
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupResult,
    ExecutionGroupStatus,
    OrchestrationContext,
    ProducerRunResult,
    execution_group_status,
    CursorPosition,
    ReadPlan,
    SourceReadEvidence,
)
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver
from enterprise_fabric_framework.producer.staging import read_staged_batch
from enterprise_fabric_framework.reconciliation import ReconciliationResult


@pytest.fixture
def sql_profile(request, tmp_path):
    if getattr(request, "param", "common") == "common":
        return COMMON_SQL_STATEMENTS_DIRECTORY

    profile = tmp_path / "company"
    shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
    # A deployment can change projection order, include extra fields and bind keys in either order.
    (profile / "load_prepared_execution.sql").write_text("""
        SELECT execution_spec_json, bronze_target AS company_target, source_to_bronze_config_id, pipeline_run_id
        FROM control.source_to_bronze_run
        WHERE source_to_bronze_config_id = :source_to_bronze_config_id AND pipeline_run_id = :pipeline_run_id
    """)
    (profile / "load_table_results.sql").write_text("""
        SELECT result_json, status, source_to_bronze_config_id, pipeline_run_id, completed_at AS company_time
        FROM control.source_to_bronze_run
        WHERE pipeline_run_id = :pipeline_run_id
        ORDER BY source_to_bronze_config_id DESC
    """)
    # Extend the first-write branch after the common checks and replay return.
    statement = profile / "record_execution_group_result.sql"
    with statement.open("a") as sql:
        sql.write("""
            INSERT control.source_to_bronze_audit_event (
                pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash
            )
            SELECT pipeline_run_id, source_to_bronze_config_id, N'COMPANY_GROUP_FINALIZED', @hash
            FROM control.source_to_bronze_run WHERE pipeline_run_id = @run_id;
        """)
    return profile


@pytest.fixture
def live_manager(sql_profile):
    connection = os.environ.get("EFB_TEST_CONTROL_SQL")
    if not connection:
        pytest.skip("EFB_TEST_CONTROL_SQL must point to a fresh development control database")
    return build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", connection, sql_statements_directory=sql_profile,
    )


@pytest.fixture
def config(live_manager):
    config_id = f"keyset_test_{uuid4().hex}"
    live_manager._sql.execute(
        """
        INSERT metadata.source_to_bronze_config (
            source_to_bronze_config_id, source_to_bronze_config_name,
            source_ref, source_reader, read_mode, bronze_target, bronze_writer, reader_options_json
        ) VALUES (
            :id, :id, N'orders', N'orders_jdbc', N'INCREMENTAL', :id, N'delta_event_log@1',
            N'{"cursor_policy":"COMPOSITE","cursor_columns":["updated_at","order_id"],
               "initial_value":["2000-01-01T00:00:00Z",0],"batch_size":1}'
        );
        """,
        {"id": config_id},
    )
    return config_id


def _prepare(live_manager, config, expected, *, candidate_id=1, passed=True, record_publication=True, enabled=True,
             features=None):
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=features or BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=enabled),
    )
    execution, = live_manager.prepare_execution(loaded).executions
    identity = {"pipeline_run_id": execution.pipeline_run_id, "source_to_bronze_config_id": config}
    live_manager.start_table(**identity, requires_checkpoint=True)
    plan = ReadPlan(payload={"limit": 1})
    pinned = live_manager.pin_read_plan(**identity, plan=plan, expected_row_version=expected)
    # Identical evidence can be replayed, including its original batch identity.
    assert pinned == live_manager.pin_read_plan(**identity, plan=plan, expected_row_version=expected)
    position = CursorPosition(schema_ref="cursor.test_keyset@1", payload={"key": {"id": candidate_id}})
    call = dict(**identity, batch_ref=pinned.batch_ref)
    live_manager.record_captured_batch(**call, next_position=position)
    live_manager.record_captured_batch(**call, next_position=position)
    if record_publication:
        live_manager.record_bronze_manifest_result(execution, BronzeManifestResult(
            **identity, bronze_target=config, batch_ref=pinned.batch_ref, completion_state="COMPLETE",
        ))
        live_manager.record_reconciliation_result(
            ReconciliationResult(
                **identity, passed=passed, status="PASSED" if passed else "FAILED", rule_results=(),
            ),
            batch_ref=pinned.batch_ref,
        )
    return call


@pytest.mark.parametrize("sql_profile", ["common", "company"], indirect=True)
def test_start_table_once_preserves_running_and_terminal_results(live_manager, config, sql_profile):
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    prepared = live_manager.prepare_execution(specs)
    identity = {"pipeline_run_id": prepared.pipeline_run_id, "source_to_bronze_config_id": config}
    barrier = Barrier(2)

    def start():
        barrier.wait(timeout=15)
        try:
            live_manager.start_table(**identity, requires_checkpoint=True)
        except BronzeTableAlreadyStartedError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as executor:
        starts = [executor.submit(start) for _ in range(2)]
        assert sum(task.result() for task in starts) == 1

    def state():
        return live_manager._sql.fetch_one("""
            SELECT status, requires_checkpoint, claimed_at, result_json, result_payload_hash
            FROM control.source_to_bronze_run
            WHERE pipeline_run_id = :pipeline_run_id AND source_to_bronze_config_id = :source_to_bronze_config_id
        """, identity)

    running = state()
    assert running["status"] == "RUNNING" and running["requires_checkpoint"]
    assert running["claimed_at"] is not None and running["result_json"] is None
    with pytest.raises(BronzeTableAlreadyStartedError):
        live_manager.start_table(**identity, requires_checkpoint=False)
    assert state() == running
    with pytest.raises(Exception, match="Table execution does not exist"):
        live_manager.start_table(**(identity | {"source_to_bronze_config_id": "missing"}), requires_checkpoint=True)

    original = ProducerRunResult(**identity, status="FAILED", error=BronzeRunError(code="SOURCE", stage="READ_SOURCE"))
    live_manager.record_bronze_run_result(original)
    terminal = state()
    reader = JdbcReader(None, url="jdbc:test", username="user", password="fixture")
    with pytest.raises(BronzeTableAlreadyStartedError):
        run_bronze_group(live_manager, prepared, resolve_reader=lambda _: reader)
    assert state() == terminal
    assert live_manager.load_table_results(prepared.pipeline_run_id) == (original,)


def test_duplicate_preflight_failure_cannot_replace_running_table(live_manager, config):
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    group = live_manager.prepare_execution(specs)
    live_manager.start_table(
        pipeline_run_id=group.pipeline_run_id, source_to_bronze_config_id=config, requires_checkpoint=True,
    )

    def missing_binding(name):
        raise LookupError(name)

    with pytest.raises(Exception, match="already started"):
        run_bronze_group(live_manager, group, resolve_reader=missing_binding)
    row = live_manager._sql.fetch_one("""
        SELECT t.status, t.result_json, p.result_json AS group_result
        FROM control.source_to_bronze_run t JOIN control.pipeline_run p ON p.pipeline_run_id = t.pipeline_run_id
        WHERE t.pipeline_run_id = :run AND t.source_to_bronze_config_id = :id
    """, {"run": group.pipeline_run_id, "id": config})
    assert row == {"status": "RUNNING", "result_json": None, "group_result": None}


def test_start_requires_frozen_incremental_mode(live_manager, config):
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    identity = dict(pipeline_run_id=live_manager.prepare_execution(specs).pipeline_run_id,
                    source_to_bronze_config_id=config)
    with pytest.raises(Exception, match="read mode"):
        live_manager.start_table(**identity, requires_checkpoint=False)
    live_manager.start_table(**identity, requires_checkpoint=True)


@pytest.mark.parametrize("change", ["suffix", "case", "run", "config"])
def test_commit_requires_exact_batch_reference(live_manager, config, change):
    call = _prepare(live_manager, config, 0)
    ref = call["batch_ref"]
    invalid = call | {
        "suffix": {"batch_ref": ref + "x"},
        "case": {"batch_ref": ref.upper()},
        "run": {"pipeline_run_id": call["pipeline_run_id"].upper()},
        "config": {"source_to_bronze_config_id": config.upper()},
    }[change]
    with pytest.raises(Exception, match="batch"):
        live_manager.commit_checkpoint(**invalid)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
    live_manager.commit_checkpoint(**call)
    with pytest.raises(Exception, match="batch"):
        live_manager.commit_checkpoint(**invalid)


@pytest.mark.parametrize("change", ["skip", "manifest", "reconciliation", "source", "warning", "source_run", "source_config"])
def test_full_success_requires_matching_evidence(live_manager, config, change):
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=True),
    )
    spec = specs[config].model_dump() | {"read_mode": "FULL", "reader_options": {}}
    execution, = live_manager.prepare_execution({config: spec}).executions
    identity = dict(pipeline_run_id=execution.pipeline_run_id, source_to_bronze_config_id=config)
    live_manager.start_table(**identity, requires_checkpoint=False)
    plan = live_manager.pin_read_plan(**identity, plan=ReadPlan(payload={}), expected_row_version=0)
    live_manager.record_captured_batch(**identity, batch_ref=plan.batch_ref, next_position=None)
    manifest = BronzeManifestResult(
        **identity, bronze_target=config, batch_ref=plan.batch_ref, completion_state="COMPLETE", published_rows=1,
    )
    live_manager.record_bronze_manifest_result(execution, manifest)
    reconciliation = ReconciliationResult(
        **identity, status={"skip": "SKIPPED", "warning": "WARNING"}.get(change, "PASSED"), rule_results=(),
    )
    live_manager.record_reconciliation_result(reconciliation, batch_ref=plan.batch_ref)
    source_read = SourceReadEvidence(
        **identity, source_ref=execution.execution_spec.source_ref, read_mode="FULL", batch_ref=plan.batch_ref,
    )
    original = ProducerRunResult(
        **identity, status="SUCCEEDED_WITH_WARNINGS" if change == "warning" else "SUCCEEDED",
        source_read=source_read, manifest=manifest, reconciliation=reconciliation,
    )
    result = original
    source_changes = {
        "source": {"batch_ref": "batch://" + "a" * 64},
        "source_run": {"pipeline_run_id": "another_run"},
        "source_config": {"source_to_bronze_config_id": "another_config"},
    }
    if change in source_changes:
        result = result.model_copy(update={"source_read": source_read.model_copy(update=source_changes[change])})
    if change == "warning":
        result = result.model_copy(update={"status": BronzeRunStatus.SUCCEEDED})
    if change == "manifest":
        result = result.model_copy(update={"manifest": manifest.model_copy(update={"published_rows": 42})})
    if change == "reconciliation":
        result = result.model_copy(update={"reconciliation": None})
    with pytest.raises(Exception, match="Successful table execution"):
        live_manager.record_bronze_run_result(result)
    with pytest.raises(RuntimeError, match="Missing terminal result"):
        live_manager.load_table_results(execution.pipeline_run_id)
    if change != "skip":
        live_manager.record_bronze_run_result(original)
        assert live_manager.load_table_results(execution.pipeline_run_id) == (original,)


def test_first_commit_conflict_and_idempotent_replay(live_manager, config):
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
    competing = [_prepare(live_manager, config, 0, candidate_id=key) for key in (1, 2)]
    barrier = Barrier(2)

    def commit(call):
        barrier.wait(timeout=15)
        try:
            live_manager.commit_checkpoint(**call)
        except CheckpointVersionConflictError:
            return None
        return call

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(commit, competing))
    assert outcomes.count(None) == 1
    winner = next(outcome for outcome in outcomes if outcome is not None)
    checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert checkpoint.row_version == 1

    next_run = _prepare(live_manager, config, 1, candidate_id=3)
    live_manager.commit_checkpoint(**next_run)
    live_manager.commit_checkpoint(**winner)
    checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert checkpoint.position.payload == {"key": {"id": 3}}
    assert checkpoint.row_version == 2


@pytest.mark.parametrize("sql_profile", ["common", "company"], indirect=True)
def test_stale_checkpoint_resume_after_serial_commit(live_manager, config, sql_profile):
    # Reach version 7 through normal commits, without editing the checkpoint row.
    for version in range(7):
        live_manager.commit_checkpoint(**_prepare(live_manager, config, version, candidate_id=version + 1))

    observed = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert observed.row_version == 7
    interrupted = _prepare(live_manager, config, observed.row_version, candidate_id=8)

    # A stopped after recording publication and reconciliation. B commits its checkpoint first.
    current = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert current == observed
    newer = _prepare(live_manager, config, current.row_version, candidate_id=9)
    live_manager.commit_checkpoint(**newer)

    resumed = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", os.environ["EFB_TEST_CONTROL_SQL"], sql_statements_directory=sql_profile,
    )

    def progress():
        return resumed._sql.fetch_one("""
            SELECT c.last_pipeline_run_id, c.row_version, c.cursor_payload, c.updated_at,
                   a.checkpoint_read_version AS a_version, a.checkpoint_committed AS a_committed,
                   b.checkpoint_read_version AS b_version, b.checkpoint_committed AS b_committed
            FROM control.source_to_bronze_checkpoint c
            JOIN control.source_to_bronze_run a ON a.source_to_bronze_config_id = c.source_to_bronze_config_id
            JOIN control.source_to_bronze_run b ON b.source_to_bronze_config_id = c.source_to_bronze_config_id
            WHERE c.source_to_bronze_config_id = :id AND a.pipeline_run_id = :a AND b.pipeline_run_id = :b
        """, {"id": config, "a": interrupted["pipeline_run_id"], "b": newer["pipeline_run_id"]})

    committed = progress()
    assert committed["a_version"] == committed["b_version"] == 7
    assert not committed["a_committed"] and committed["b_committed"]
    assert committed["last_pipeline_run_id"] == newer["pipeline_run_id"]
    assert committed["row_version"] == 8
    assert json.loads(committed["cursor_payload"]) == {"key": {"id": 9}}

    with pytest.raises(CheckpointVersionConflictError, match=config):
        resumed.commit_checkpoint(**interrupted)
    assert progress() == committed
    resumed.commit_checkpoint(**newer)
    assert progress() == committed
    with pytest.raises(Exception, match="matching running incremental batch"):
        resumed.commit_checkpoint(**(newer | {"batch_ref": interrupted["batch_ref"]}))
    assert progress() == committed


@pytest.mark.parametrize("check", ["schema", "quality"])
def test_checkpoint_requires_enabled_checks(live_manager, config, check):
    if check == "schema":
        live_manager._sql.execute("""
            INSERT metadata.source_to_bronze_schema_policy (
                source_to_bronze_config_id, schema_ref, schema_mode, schema_columns_json
            ) VALUES (:id, N'orders', N'STRICT', N'[{"name":"order_id","data_type":"bigint","nullable":true}]')
        """, {"id": config})
    features = BronzeFeatures(schema_enabled=check == "schema", data_quality=check == "quality")
    call = _prepare(live_manager, config, 0, features=features)
    with pytest.raises(Exception, match="Checkpoint requires"):
        live_manager.commit_checkpoint(**call)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


def test_candidate_cannot_commit_without_evidence_for_its_batch(live_manager, config):
    calls = (
        _prepare(live_manager, config, 0, record_publication=False),
        _prepare(live_manager, config, 0, passed=False),
    )
    for call in calls:
        with pytest.raises(Exception, match="complete publication and passed reconciliation"):
            live_manager.commit_checkpoint(**call)
    with pytest.raises(Exception, match="matching running incremental batch"):
        live_manager.commit_checkpoint(**(calls[1] | {"batch_ref": calls[0]["batch_ref"]}))
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


@pytest.mark.parametrize("enabled,status,allowed", [
    (True, "FAILED", False),
    (True, "SKIPPED", False),
    (False, "PASSED", False),
    (True, "WARNING", True),
    (False, "SKIPPED", True),
])
def test_sql_reconciliation_commit_gate(live_manager, config, enabled, status, allowed):
    live_manager.commit_checkpoint(**_prepare(live_manager, config, 0))
    call = _prepare(live_manager, config, 1, candidate_id=2, enabled=enabled)
    # Simulate stored evidence from an older producer, bypassing Python result validation.
    live_manager._sql.execute("""
        UPDATE control.source_to_bronze_reconciliation_result SET status = :status
        WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
    """, {"run": call["pipeline_run_id"], "id": config, "status": status})
    if allowed:
        live_manager.commit_checkpoint(**call)
    else:
        with pytest.raises(Exception, match="complete publication and passed reconciliation"):
            live_manager.commit_checkpoint(**call)
    checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert checkpoint.row_version == (2 if allowed else 1)
    assert checkpoint.position.payload == {"key": {"id": 2 if allowed else 1}}


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("warehouse")
    pytest.importorskip("pyspark")
    if not os.environ.get("EFB_TEST_SPARK_DELTA"):
        pytest.skip("EFB_TEST_SPARK_DELTA enables the local Spark/Delta round trip")
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2").config("spark.sql.warehouse.dir", str(tmp_path))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    try:
        yield spark
    finally:
        spark.stop()


def test_compound_reader_through_public_spark_sql_path(live_manager, config, spark):
    class FixtureJdbc(JdbcReader):
        def snapshot(self, table_name):
            return spark.sql("""
                SELECT timestamp '2026-12-12 10:00:00.123456' AS updated_at, id AS order_id
                FROM range(420,422)
            """)

    reader = FixtureJdbc(spark, url="jdbc:test", username="user", password="fixture")
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    resolver = SourceReaderResolver({"orders_jdbc": lambda: reader})
    for version, order_id in enumerate((420, 421, 421), start=1):
        result, = run_bronze_group(
            live_manager, live_manager.prepare_execution(loaded), resolve_reader=resolver.resolve,
        ).run_results
        assert result.status == "SUCCEEDED", result.to_json()
        assert result.manifest.published_rows == (0 if version == 3 else 1)
        checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
        assert checkpoint.row_version == version
        assert checkpoint.position.payload["key"] == ["2026-12-12T10:00:00.123456+00:00", order_id]
    assert spark.sql(f"SELECT count(*) = 2 AND count(DISTINCT order_id) = 2 FROM {config}").first()[0]


@pytest.fixture
def postgres_source(monkeypatch):
    url = os.environ.get("LOCAL_POSTGRES_JDBC_URL")
    if not url or os.environ.get("EFB_TEST_POSTGRES") != "1":
        pytest.skip("set EFB_TEST_POSTGRES=1 and LOCAL_POSTGRES_JDBC_URL for the PostgreSQL acceptance test")
    monkeypatch.setenv("CONTROL_PLANE_CONNECTION_STRING", os.environ["EFB_TEST_CONTROL_SQL"])
    monkeypatch.setenv("SQL_STATEMENTS_DIRECTORY", str(COMMON_SQL_STATEMENTS_DIRECTORY))
    monkeypatch.setenv("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL")
    monkeypatch.setenv("VERBOSE", "true")
    properties = {"user": os.environ["LOCAL_POSTGRES_JDBC_USERNAME"],
                  "password": os.environ["LOCAL_POSTGRES_JDBC_PASSWORD"],
                  "driver": "org.postgresql.Driver"}
    return url, properties


@pytest.fixture
def checked_postgres(live_manager, spark, postgres_source, tmp_path):
    url, properties = postgres_source
    config_id = f"checked_{uuid4().hex}"
    source = f"public.{config_id}"
    root = os.environ.get("EFB_TEST_STAGING_ROOT", str(tmp_path / "stage"))
    # A nullable expression lets PostgreSQL accept the later DQ violation.
    spark.sql("""
        SELECT id, CASE WHEN id > 0 THEN 'ready' END AS label FROM range(1, 3)
    """).write.jdbc(url, source, properties=properties)
    live_manager._sql.execute("""
        INSERT metadata.source_to_bronze_config (
            source_to_bronze_config_id, source_to_bronze_config_name, source_ref, source_reader,
            read_mode, bronze_target, bronze_writer, reader_options_json
        ) VALUES (:id, :id, :source, N'local_postgres_jdbc', N'INCREMENTAL', :id, N'delta_event_log@1',
                  N'{"cursor_policy":"NUMERIC","cursor_column":"id","initial_value":0}');
        INSERT metadata.source_to_bronze_schema_policy (
            source_to_bronze_config_id, schema_ref, schema_mode, schema_columns_json
        ) VALUES (:id, N'orders@1', N'STRICT', N'[{"name":"id","data_type":"bigint","nullable":true},
                                                  {"name":"label","data_type":"string","nullable":true}]');
        INSERT metadata.source_to_bronze_dq_rule (
            source_to_bronze_config_id, rule_id, rule_order, capability_ref, column_names_json, severity, failure_action
        ) VALUES (:id, N'label_required', 0, N'not_null@1', N'["label"]', N'CRITICAL', N'FAIL');
        INSERT metadata.source_to_bronze_reconciliation_rule (
            source_to_bronze_config_id, rule_id, rule_order, capability_ref, severity, failure_action
        ) VALUES (:id, N'balance', 0, N'row_count_balance@1', N'CRITICAL', N'FAIL');
    """, {"id": config_id, "source": source})

    return config_id, source, root


def test_postgres_activity_processes(live_manager, spark, checked_postgres, postgres_source, tmp_path, monkeypatch):
    """Every task starts its own interpreter. Verify the resulting Delta files from another JVM."""
    from examples.source_to_bronze.postgresql_multi_activity import run_local

    config_id, source, root = checked_postgres
    warehouse = tmp_path / "child_warehouse"
    submit = os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell").removesuffix("pyspark-shell")
    monkeypatch.setenv("PYSPARK_SUBMIT_ARGS", submit + " --master local[2] --conf spark.sql.shuffle.partitions=2 "
                       f"--conf spark.sql.catalogImplementation=in-memory --conf spark.sql.warehouse.dir={warehouse} pyspark-shell")
    # Inject a new source row and a different staging commit between independent processes.
    url, properties = postgres_source
    launch = run_local._child

    def mutate_after_capture(task, **params):
        result = launch(task, **params)
        if task is run_local.read_source:
            spark.sql("SELECT 3L AS id, 'later' AS label").write.jdbc(url, source, mode="append", properties=properties)
            spark.sql("SELECT 4L AS id, 'extra' AS label").write.format("delta").mode("append").save(
                result["staging_path"],
            )
        return result

    monkeypatch.setattr(run_local, "_child", mutate_after_capture)
    output = run_local.run_local(source_to_bronze_config_ids=[config_id], features=BronzeFeatures(staging_root=root))
    assert output["status"] == "SUCCEEDED", output
    result, = live_manager.load_table_results(output["pipeline_run_id"])
    assert result.manifest.published_rows == 2
    assert result.schema_validation.passed and result.quality.overall_status == "PASSED"
    assert result.reconciliation.passed
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id).row_version == 1
    published = spark.read.format("delta").load(str(warehouse / config_id))
    assert published.selectExpr("count(*) = 2 AND sum(id) = 3 AND count(label) = 2").first()[0]


@pytest.mark.parametrize("split", [True, False])
def test_postgres_all_checks_and_staging(live_manager, spark, postgres_source, checked_postgres, split):
    """A bad second batch must leave the first publication and checkpoint intact."""
    from examples.run_postgresql_pipeline import PipelineRequest, run_pipeline
    from examples.source_to_bronze.postgresql_multi_activity.run_local import run_local

    config_id, source, root = checked_postgres
    url, properties = postgres_source

    def run(expected_status):
        if split:
            summary = run_local(source_to_bronze_config_ids=[config_id], features=BronzeFeatures(staging_root=root),
                                mode="in-process")
            group = finalize_bronze_group(live_manager, summary["pipeline_run_id"])
        else:
            group = run_pipeline(
                PipelineRequest(run_mode="bronze_only", bronze_config_ids=(config_id,)),
                enable_schema=True, enable_dq=True, enable_reconciliation=True, enable_staging=True, staging_root=root,
            ).bronze
        assert group.status == expected_status, group.to_json()
        result, = live_manager.load_table_results(group.pipeline_run_id)
        assert group.run_results == (result,)
        execution = live_manager.load_prepared_execution(group.pipeline_run_id, config_id)
        assert execution.execution_spec.features == BronzeFeatures(staging_root=root)
        ref = result.source_read.batch_ref
        path, version = live_manager.load_staging_evidence(execution, batch_ref=ref)
        assert (path, version) == (f"{root}/{config_id}/{group.pipeline_run_id}/", 0)
        staged = read_staged_batch(
            spark, execution, batch_ref=ref, staging_path=path, staging_delta_version=version,
        )
        assert result.schema_validation.status == "PASSED"
        for relation, evidence in (
            ("schema_result", result.schema_validation), ("quality_result", result.quality),
            ("manifest", result.manifest), ("reconciliation_result", result.reconciliation),
        ):
            row = live_manager._sql.fetch_one(f"""
                SELECT result_json FROM control.source_to_bronze_{relation}
                WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
            """, {"run": group.pipeline_run_id, "id": config_id})
            if evidence is None:
                assert row is None
            else:
                payload = json.loads(row["result_json"])
                if relation == "reconciliation_result":
                    assert payload.pop("batch_ref") == ref
                assert payload == evidence.model_dump(mode="json")
        return result, staged

    first, staged = run("SUCCEEDED")
    assert staged.selectExpr("count(*) = 2 AND sum(id) = 3").first()[0]
    assert first.quality.overall_status == "PASSED"
    assert first.quality.rule_results[0].passed_rows == 2
    assert first.manifest.batch_ref == first.source_read.batch_ref
    assert first.manifest.completion_state == "COMPLETE"
    assert first.manifest.selected_rows == first.manifest.published_rows == 2
    history = f"DESCRIBE HISTORY {config_id} LIMIT 1"
    published_version = spark.sql(history).first().version
    if first.manifest.commit_evidence_status == "AVAILABLE":
        assert first.manifest.delta_version == published_version
    else:
        assert first.manifest.commit_evidence_status == "UNAVAILABLE"
        assert first.manifest.delta_version is None and first.manifest.target_commit_ref is None
    assert first.reconciliation.status == "PASSED"
    balance, = first.reconciliation.rule_results
    assert balance.expected_rows == balance.actual_rows == 2
    checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id)
    assert checkpoint.row_version == 1 and checkpoint.position.payload["key"] == 2

    spark.sql("SELECT 3L AS id, CAST(NULL AS STRING) AS label").write.jdbc(
        url, source, mode="append", properties=properties,
    )
    blocked, staged = run("PARTIAL_FAILURE")
    assert staged.selectExpr("count(*) = 1 AND max(id) = 3 AND count(label) = 0").first()[0]
    assert blocked.status == "FAILED"
    assert blocked.error.code == "QUALITY_CRITICAL_FAILURE"
    assert blocked.quality.overall_status == "FAILED"
    assert blocked.quality.rule_results[0].failed_rows == 1
    assert blocked.manifest is None and blocked.reconciliation is None
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id) == checkpoint
    assert spark.sql(history).first().version == published_version
    assert spark.table(config_id).selectExpr("count(*) = 2 AND sum(id) = 3 AND count(label) = 2").first()[0]


def test_postgres_templates_through_entry_point(live_manager, spark, postgres_source, monkeypatch, tmp_path, caplog):
    """Requires an isolated PostgreSQL fixture with CREATE TABLE privileges."""
    from examples.source_to_bronze.postgresql_single_activity import ingest_postgresql_to_bronze as entry

    url, properties = postgres_source
    prefix = f"orders_{uuid4().hex}"
    source = f"public.{prefix}"
    spark.sql("""
        SELECT id AS order_id, timestamp '2026-01-01 00:00:00' AS updated_at
        FROM range(1, 5, 2)
    """).write.jdbc(url, source, properties=properties)
    spark.sql("""
        SELECT * FROM VALUES
            (15L, timestamp '2026-01-01 00:00:00.123456'),
            (1L,  timestamp '2026-01-01 00:00:00.123457'),
            (7L,  timestamp '2026-01-01 00:00:00.123456'),
            (12L, timestamp '2026-01-01 00:00:00.123456'),
            (9L,  timestamp '2026-01-01 00:00:00.123456')
        AS events(event_id, changed_at)
    """).write.jdbc(url, f"{source}_events", properties=properties)
    templates = {
        "events": {"cursor_policy": "COMPOSITE", "cursor_columns": ["changed_at", "event_id"],
                   "initial_value": ["2026-01-01T11:00:00.123456+11:00", 7], "batch_size": 2},
        "full": {},
        "numeric": {"cursor_policy": "NUMERIC", "cursor_column": "order_id", "initial_value": 0},
        "composite": {"cursor_policy": "COMPOSITE", "cursor_columns": ["updated_at", "order_id"],
                      "initial_value": ["2000-01-01T00:00:00Z", 0], "batch_size": 1},
        "ts": {"cursor_policy": "TIMESTAMP", "cursor_column": "updated_at",
               "initial_value": "2000-01-01T00:00:00Z"},
    }
    for name, options in templates.items():
        live_manager._sql.execute("""
            INSERT metadata.source_to_bronze_config (
                source_to_bronze_config_id, source_to_bronze_config_name, source_ref, source_reader,
                read_mode, bronze_target, bronze_writer, reader_options_json
            ) VALUES (:id, :id, :source, N'local_postgres_jdbc', :mode, :id, N'delta_event_log@1', :options)
        """, {"id": f"{prefix}_{name}", "source": f"{source}_events" if name == "events" else source,
               "mode": "INCREMENTAL" if options else "FULL",
               "options": json.dumps(options)})

    root = os.environ.get("EFB_TEST_STAGING_ROOT", str(tmp_path / "stage"))
    caplog.set_level("INFO", logger="enterprise_fabric_framework.producer.staging")

    def run(day, **expected):
        class Clock:
            @staticmethod
            def now(tz):
                return datetime(2026, 1, day, tzinfo=UTC)

        monkeypatch.setattr(entry, "datetime", Clock)
        outcome = entry.ingest_postgresql(
            execution_group_id=None,
            source_to_bronze_config_ids=[f"{prefix}_{key}" for key in expected],
            features=BronzeFeatures(
                schema_enabled=False, data_quality=False, reconciliation=False,
                staging_root=root if day < 3 else None,
            ),
        )
        assert outcome.status == "SUCCEEDED", outcome.to_json()
        parent = PipelineResult(bronze=outcome)
        restored = PipelineResult.from_json(parent.to_json())
        summary = json.loads(restored.summary_json())["bronze"]
        assert len(restored.summary_json().encode()) < len(outcome.to_json().encode())
        assert summary["status"] == outcome.status
        assert summary["tables"] == [
            {"source_to_bronze_config_id": item.source_to_bronze_config_id, "status": item.status}
            for item in outcome.run_results
        ]
        saved = live_manager.load_table_results(summary["pipeline_run_id"])
        by_id = {item.source_to_bronze_config_id: item for item in saved}
        assert tuple(by_id[table["source_to_bronze_config_id"]] for table in summary["tables"]) == outcome.run_results
        live_manager.record_execution_group_result(restored.bronze)
        replay = finalize_bronze_group(live_manager, outcome.pipeline_run_id)
        assert replay.run_results == tuple(sorted(outcome.run_results, key=lambda r: r.source_to_bronze_config_id))
        for result in outcome.run_results:
            name = result.source_to_bronze_config_id.removeprefix(prefix + "_")
            assert result.manifest.published_rows == expected[name]
            row = live_manager._sql.fetch_one("""
                SELECT staging_path, staging_delta_version, batch_ref, read_plan_json
                FROM control.source_to_bronze_run
                WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
            """, {"run": outcome.pipeline_run_id, "id": result.source_to_bronze_config_id})
            audit_key = f"run={outcome.pipeline_run_id} config={result.source_to_bronze_config_id} batch={row['batch_ref']}"
            assert f"{audit_key} stage=PUBLISH_BRONZE status=SUCCEEDED published_rows={expected[name]}" in caplog.text
            assert f"{audit_key} stage=RECORD_TABLE_RESULT status=SUCCEEDED outcome=SUCCEEDED" in caplog.text
            if day < 3:
                path = f"{root}/{result.source_to_bronze_config_id}/{outcome.pipeline_run_id}/"
                assert row["staging_path"] == path and row["staging_delta_version"] == 0
                assert f"status=SUCCEEDED path={path} staging_delta_version=0" in caplog.text
                assert spark.read.format("delta").option("versionAsOf", 0).load(path).count() == expected[name]
            else:
                assert row["staging_path"] is None and row["staging_delta_version"] is None
            checkpoint = live_manager.fetch_source_checkpoint(
                source_to_bronze_config_id=result.source_to_bronze_config_id,
            )
            assert (checkpoint is None) == (name == "full")
            if checkpoint:
                assert checkpoint.position.schema_ref.startswith("cursor.")
                assert checkpoint.row_version == day
            if name == "events":
                initial = ["2026-01-01T00:00:00.123456+00:00", 7]
                split = ["2026-01-01T00:00:00.123456+00:00", 12]
                last = ["2026-01-01T00:00:00.123457+00:00", 1]
                after, through = {1: (initial, split), 2: (split, last), 3: (last, last)}[day]
                identity = {"source": f"{source}_events", "columns": ["changed_at", "event_id"]}
                plan = ReadPlan.from_json(row["read_plan_json"])
                assert plan.payload == {**identity, "after": after, "through": through}
                assert checkpoint.position.schema_ref == "cursor.composite@1"
                assert checkpoint.position.payload == {**identity, "key": through}

        return outcome

    first = run(1, events=2, full=2, ts=0, numeric=2, composite=1)
    assert spark.sql(f"""
        SELECT sort_array(collect_list(event_id)) = array(9L, 12L) FROM {prefix}_events
    """).first()[0]
    spark.sql("SELECT 5L AS order_id, timestamp '2026-01-03 00:00:00' AS updated_at").write.jdbc(
        url, source, mode="append", properties=properties,
    )
    run(2, events=2, ts=2, numeric=1, composite=1)
    run(3, events=0, ts=0, numeric=0, composite=1)
    assert spark.sql(f"""
        SELECT count(*) = 4
           AND sort_array(collect_list(event_id)) = array(1L, 9L, 12L, 15L)
           AND count_if(changed_at = timestamp '2026-01-01 00:00:00.123456' AND event_id <> 1) = 3
           AND count_if(changed_at = timestamp '2026-01-01 00:00:00.123457' AND event_id = 1) = 1
        FROM {prefix}_events
    """).first()[0]
    for name in ("numeric", "composite"):
        assert spark.sql(f"SELECT count(*) = 3 AND sum(order_id) = 9 FROM {prefix}_{name}").first()[0]

    full = next(r for r in first.run_results if r.source_to_bronze_config_id == f"{prefix}_full")
    _verify_staging_recovery(live_manager, spark, full, root)


@pytest.mark.parametrize("missing", ["updated_at", "order_id"])
def test_postgres_composite_rejects_null_keys(live_manager, spark, postgres_source, config, missing):
    from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import ingest_postgresql

    url, properties = postgres_source
    source = f"public.{config}"
    spark.sql(f"""
        SELECT CASE WHEN id = 1 OR '{missing}' <> 'order_id' THEN id END AS order_id,
               CASE WHEN id = 1 OR '{missing}' <> 'updated_at' THEN timestamp '2026-01-01' END AS updated_at
        FROM range(1, 3)
    """).write.jdbc(url, source, properties=properties)
    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config
        SET source_reader = N'local_postgres_jdbc', source_ref = :source
        WHERE source_to_bronze_config_id = :id
    """, {"source": source, "id": config})
    group = ingest_postgresql(
        execution_group_id=None, source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    assert group.status == "PARTIAL_FAILURE", group.to_json()
    result, = live_manager.load_table_results(group.pipeline_run_id)
    assert result.error.stage == "PLAN_READ"
    assert result.source_read is None and result.manifest is None
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
    assert not spark.catalog.tableExists(config)


@pytest.mark.parametrize("change", ["delete", "move", "empty", "numeric", "null"])
def test_postgres_keyset_progress_matches_materialized_batch(
    live_manager, spark, postgres_source, config, monkeypatch, tmp_path, change,
):
    from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import ingest_postgresql

    url, properties = postgres_source
    source = f"public.{config}"
    spark.sql("""
        SELECT CASE WHEN id > 0 THEN id END AS order_id, timestamp '2026-01-01 00:00:00.123456' AS updated_at
        FROM range(1, 4)
    """).write.jdbc(url, source, properties=properties)
    options = (
        {"cursor_policy": "NUMERIC", "cursor_column": "order_id", "initial_value": 0}
        if change == "numeric" else
        {"cursor_policy": "COMPOSITE", "cursor_columns": ["updated_at", "order_id"],
         "initial_value": ["2000-01-01T00:00:00Z", 0]}
    )
    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config
        SET source_reader = N'local_postgres_jdbc', source_ref = :source, reader_options_json = :options
        WHERE source_to_bronze_config_id = :id
    """, {"source": source, "id": config, "options": json.dumps(options | {"batch_size": 2})})

    def mutate(sql):
        props = spark._jvm.java.util.Properties()
        props.setProperty("user", properties["user"])
        props.setProperty("password", properties["password"])
        connection = spark._jvm.org.postgresql.Driver().connect(url, props)
        try:
            connection.createStatement().executeUpdate(sql)
        finally:
            connection.close()

    read_batch = JdbcReader.read_batch

    def read_during_changes(reader, config, *, plan):
        # The plan has been persisted. Move the boundary beyond the pinned range or remove it.
        if change == "move":
            mutate(f"UPDATE {source} SET order_id = 4 WHERE order_id = 2")
        elif change == "null":
            mutate(f"UPDATE {source} SET order_id = NULL WHERE order_id = 2")
        elif change == "empty":
            mutate(f"DELETE FROM {source} WHERE order_id <= 2")
        else:
            mutate(f"DELETE FROM {source} WHERE order_id = 2")
        batch = read_batch(reader, config, plan=plan)
        if change == "move":
            # A later Spark action must not fetch a different range from JDBC.
            mutate(f"DELETE FROM {source} WHERE order_id = 1")
        return batch

    monkeypatch.setattr(JdbcReader, "read_batch", read_during_changes)
    group = ingest_postgresql(
        execution_group_id=None, source_to_bronze_config_ids=[config],
        features=BronzeFeatures(
            schema_enabled=False, data_quality=False, reconciliation=False,
            staging_root=str(tmp_path / "stage") if change == "move" else None,
        ),
    )
    if change == "null":
        assert group.status == "PARTIAL_FAILURE", group.to_json()
        failed, = live_manager.load_table_results(group.pipeline_run_id)
        assert failed.error.stage == "READ_SOURCE"
        assert failed.manifest is None
        assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
        assert not spark.catalog.tableExists(config)
        return
    assert group.status == "SUCCEEDED", group.to_json()
    result, = group.run_results
    row = live_manager._sql.fetch_one("""
        SELECT read_plan_json, next_cursor_payload FROM control.source_to_bronze_run
        WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
    """, {"run": group.pipeline_run_id, "id": config})
    plan = ReadPlan.from_json(row["read_plan_json"])
    timestamp = "2026-01-01T00:00:00.123456+00:00"
    assert plan.payload["through"] == (2 if change == "numeric" else [timestamp, 2])
    expected = 0 if change == "empty" else 1
    assert result.source_read.selected_rows == result.manifest.published_rows == expected
    assert spark.table(config).selectExpr(
        f"count(*) = {expected} AND coalesce(max(order_id), 0) = {expected}"
    ).first()[0]
    checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert checkpoint.position.payload == json.loads(row["next_cursor_payload"])
    if change == "empty":
        assert checkpoint.position.payload["key"] == plan.payload["after"]
    else:
        assert checkpoint.position.payload["key"] == (1 if change == "numeric" else [timestamp, 1])


@pytest.mark.parametrize("initial", [
    ["2000-01-01T00:00:00Z"], ["2000-01-01T00:00:00", 0], ["2000-01-01T00:00:00Z", True],
])
def test_postgres_composite_invalid_initial_position(live_manager, spark, postgres_source, config, initial):
    from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import ingest_postgresql

    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config
        SET source_reader = N'local_postgres_jdbc',
            reader_options_json = JSON_MODIFY(reader_options_json, '$.initial_value', JSON_QUERY(:initial))
        WHERE source_to_bronze_config_id = :id
    """, {"id": config, "initial": json.dumps(initial)})
    group = ingest_postgresql(
        execution_group_id=None, source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    assert group.status == "PARTIAL_FAILURE", group.to_json()
    failed, = live_manager.load_table_results(group.pipeline_run_id)
    assert failed.error.stage == "VALIDATE_CAPABILITIES"
    assert failed.error.code == "INVALID_SOURCE_PARAMETERS"
    assert failed.source_read is None and failed.manifest is None
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
    assert not spark.catalog.tableExists(config)


@pytest.mark.parametrize("failure", ["invalid_checkpoint", "commit_failure"])
def test_postgres_composite_empty_start_and_failed_progress(
    live_manager, spark, postgres_source, config, tmp_path, monkeypatch, failure,
):
    from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import ingest_postgresql

    url, properties = postgres_source
    source = f"public.{config}"
    orders = spark.sql("SELECT 42L AS order_id, timestamp '2026-01-01 00:00:00.123456' AS updated_at")
    orders.limit(0).write.jdbc(url, source, properties=properties)
    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config
        SET source_reader = N'local_postgres_jdbc', source_ref = :source
        WHERE source_to_bronze_config_id = :id
    """, {"source": source, "id": config})

    def run(expected_status):
        group = ingest_postgresql(
            execution_group_id=None, source_to_bronze_config_ids=[config],
            features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
        )
        assert group.status == expected_status, group.to_json()
        result, = live_manager.load_table_results(group.pipeline_run_id)
        assert group.run_results == (result,)
        return result

    first = run("SUCCEEDED")
    assert first.source_read.selected_rows == first.manifest.published_rows == 0
    assert spark.table(config).count() == 0
    history = f"DESCRIBE HISTORY {config} LIMIT 1"
    empty_version = spark.sql(history).first().version
    initial = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    assert initial.row_version == 1
    assert initial.position.schema_ref == "cursor.composite@1"
    assert initial.position.payload["key"] == ["2000-01-01T00:00:00+00:00", 0]

    orders.write.jdbc(url, source, mode="append", properties=properties)
    if failure == "invalid_checkpoint":
        # The stored JSON is valid but the timestamp has no timezone.
        live_manager._sql.execute("""
            UPDATE control.source_to_bronze_checkpoint
            SET cursor_payload = JSON_MODIFY(cursor_payload, '$.key[0]', N'2000-01-01T00:00:00')
            WHERE source_to_bronze_config_id = :id
        """, {"id": config})
    else:
        # Fail after both writes, before the manager can commit the transaction.
        profile = tmp_path / "failed_commit"
        shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
        statement = profile / "commit_checkpoint.sql"
        sql, marker, _ = statement.read_text().rpartition("SELECT N'COMMITTED' AS commit_status;")
        assert marker and "SET checkpoint_committed = 1" in sql
        statement.write_text(sql + "THROW 51998, 'Injected checkpoint failure.', 1;")
        monkeypatch.setenv("SQL_STATEMENTS_DIRECTORY", str(profile))

    before = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
    failed = run("PARTIAL_FAILURE")
    assert failed.status == "FAILED"
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) == before
    row = live_manager._sql.fetch_one("""
        SELECT r.checkpoint_committed, r.read_plan_json, r.next_cursor_payload, c.last_pipeline_run_id
        FROM control.source_to_bronze_run r
        JOIN control.source_to_bronze_checkpoint c ON c.source_to_bronze_config_id = r.source_to_bronze_config_id
        WHERE r.pipeline_run_id = :run AND r.source_to_bronze_config_id = :id
    """, {"run": failed.pipeline_run_id, "id": config})
    assert not row["checkpoint_committed"]
    assert row["last_pipeline_run_id"] == first.pipeline_run_id
    if failure == "invalid_checkpoint":
        assert failed.error.stage == "PLAN_READ"
        assert row["read_plan_json"] is None and row["next_cursor_payload"] is None
        assert failed.source_read is None and failed.manifest is None
        assert spark.sql(history).first().version == empty_version
        assert spark.table(config).count() == 0
    else:
        assert failed.error.stage == "COMMIT_CHECKPOINT"
        assert failed.manifest.completion_state == "COMPLETE"
        assert failed.manifest.published_rows == 1
        assert json.loads(row["next_cursor_payload"])["key"] == ["2026-01-01T00:00:00.123456+00:00", 42]
        assert spark.sql(history).first().version == empty_version + 1
        assert spark.table(config).selectExpr(
            "count(*) = 1 AND max(order_id) = 42 AND max(updated_at) = timestamp '2026-01-01 00:00:00.123456'"
        ).first()[0]


def _verify_staging_recovery(live_manager, spark, result, root):
    path = f"{root}/{result.source_to_bronze_config_id}/{result.pipeline_run_id}/"
    # The recovery session must ignore a later commit carrying a different batch tag.
    other = "batch://" + "b" * 64
    spark.sql("SELECT 99L AS order_id, current_timestamp() AS updated_at").write.format(
        "delta"
    ).mode("append").option("userMetadata", other).save(path)
    session = spark.newSession()
    execution = live_manager.load_prepared_execution(result.pipeline_run_id, result.source_to_bronze_config_id)
    assert execution.execution_spec.features == BronzeFeatures(
        schema_enabled=False, data_quality=False, reconciliation=False, staging_root=root,
    )
    ref = result.manifest.batch_ref
    with pytest.raises(LookupError):
        live_manager.load_staging_evidence(execution, batch_ref=other)
    location, version = live_manager.load_staging_evidence(execution, batch_ref=ref)
    assert (location, version) == (path, 0)
    with pytest.raises(RuntimeError, match="initial staging commit"):
        read_staged_batch(
            session, execution, batch_ref=other, staging_path=location, staging_delta_version=version,
        )
    restored = read_staged_batch(
        session, execution, batch_ref=ref, staging_path=location, staging_delta_version=version,
    )
    assert restored.selectExpr("count(*) = 2 AND sum(order_id) = 4").first()[0]
    assert session.read.format("delta").load(path).count() == 3
    assert session.table(result.manifest.bronze_target).count() == 2


@pytest.mark.parametrize("invalid", ["path", "version"])
def test_staging_evidence_is_required_and_replay_safe(live_manager, config, invalid):
    root = "Files/_staging/source_to_bronze"
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False, staging_root=root),
    )
    run = live_manager.prepare_execution(loaded).pipeline_run_id
    identity = {"pipeline_run_id": run, "source_to_bronze_config_id": config}
    live_manager.start_table(**identity, requires_checkpoint=True)
    pinned = live_manager.pin_read_plan(**identity, plan=ReadPlan(payload={"limit": 1}), expected_row_version=0)
    candidate = CursorPosition(schema_ref="cursor.test_keyset@1", payload={"key": 1})
    capture = dict(**identity, batch_ref=pinned.batch_ref, next_position=candidate)
    with pytest.raises(Exception, match="Staging evidence"):
        live_manager.record_captured_batch(**capture)
    with pytest.raises(Exception, match="matching running read plan"):
        live_manager.record_captured_batch(
            **(capture | {"batch_ref": pinned.batch_ref + "x"}),
            staging_path=f"{root}/{config}/{run}/", staging_delta_version=0,
        )
    with pytest.raises(Exception, match="Staging evidence"):
        live_manager.record_captured_batch(**capture, staging_path="Files/wrong/", staging_delta_version=0)
    path = f"{root}/{config}/{run}/"
    execution = live_manager.load_prepared_execution(run, config)
    wrong_path = f"{root}/another/other/" if invalid == "path" else path
    wrong_version = 42 if invalid == "version" else 0
    for bad_path, version in ((wrong_path, wrong_version), (path.swapcase(), 0), (path + " ", 0)):
        with pytest.raises(Exception, match="Staging evidence"):
            live_manager.record_captured_batch(**capture, staging_path=bad_path, staging_delta_version=version)
    with pytest.raises(LookupError):
        live_manager.load_staging_evidence(execution, batch_ref=pinned.batch_ref)
    for _ in range(2):
        live_manager.record_captured_batch(**capture, staging_path=path, staging_delta_version=0)
    with pytest.raises(Exception, match="Conflicting captured batch replay"):
        live_manager.record_captured_batch(**capture, staging_path=path, staging_delta_version=1)
    assert live_manager.load_staging_evidence(execution, batch_ref=pinned.batch_ref) == (path, 0)
    # Legacy or corrupted evidence must fail before Spark opens a path.
    live_manager._sql.execute("""
        UPDATE control.source_to_bronze_run SET staging_path = :path, staging_delta_version = :version
        WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
    """, {"path": wrong_path, "version": wrong_version, "run": run, "id": config})
    with pytest.raises(ValueError, match="Staging evidence"):
        live_manager.load_staging_evidence(execution, batch_ref=pinned.batch_ref)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


@pytest.mark.parametrize("platform", ["fabric", "databricks"])
def test_external_run_lineage_round_trip(live_manager, config, platform):
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    context = OrchestrationContext(orchestrator=platform, run_id=uuid4().hex, step_run_id=uuid4().hex)
    if platform == "fabric":
        group = live_manager.prepare_execution(
            specs, fabric_pipeline_run_id=context.run_id, fabric_operation_id=context.step_run_id,
        )
    else:
        group = live_manager.prepare_execution(specs, orchestration_context=context)
    assert group.orchestration_context == context
    row = live_manager._sql.fetch_one("""
        SELECT pipeline_run_id FROM control.pipeline_run
        WHERE orchestrator = :platform AND orchestrator_run_id = :parent AND orchestrator_step_run_id = :step
    """, {"platform": platform, "parent": context.run_id, "step": context.step_run_id})
    assert row["pipeline_run_id"] == group.pipeline_run_id


def test_registered_selection_and_allocation_rollback(live_manager):
    """Verify actual SQL membership, disabled records, and the registered configuration FK."""
    prefix = "selection_" + uuid4().hex
    daily, disabled_group = prefix + "_daily", prefix + "_off"
    for name, enabled in [(daily, 1), (disabled_group, 0)]:
        live_manager._sql.execute("""
            INSERT metadata.execution_group(execution_group_id, execution_group_name, enabled)
            VALUES (:id, :id, :enabled)
        """, {"id": name, "enabled": enabled})
    a, b, off = [prefix + suffix for suffix in ("_a", "_b", "_off")]
    for config_id, group_id, enabled in [(a, daily, 1), (b, disabled_group, 1), (off, daily, 0)]:
        live_manager._sql.execute("""
            INSERT metadata.source_to_bronze_config (
                source_to_bronze_config_id, source_to_bronze_config_name, execution_group_id, enabled,
                source_ref, source_reader, read_mode, bronze_target, bronze_writer
            ) VALUES (:id, :id, :group_id, :enabled, N'dbo.orders', N'crm_jdbc',
                      N'FULL', :id, N'delta_event_log@1')
        """, {"id": config_id, "group_id": group_id, "enabled": enabled})
    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)

    def load(group_id=None, ids=None):
        return live_manager.load_configurations(group_id, source_to_bronze_config_ids=ids, features=features)

    assert list(load(daily)) == [a]
    assert list(load(daily, [a])) == [a]
    for group_id, ids in [(daily, [b]), (disabled_group, None), (None, [off]), (None, [a, prefix])]:
        with pytest.raises(LookupError):
            load(group_id, ids)
    loaded = load(ids=[b, a])
    prepared = live_manager.prepare_execution(loaded)
    assert [item.source_to_bronze_config_id for item in prepared.executions] == [b, a]
    assert all(item.pipeline_run_id == prepared.pipeline_run_id for item in prepared.executions)
    assert live_manager.prepare_execution(loaded).pipeline_run_id != prepared.pipeline_run_id
    with pytest.raises(Exception, match="FK_bronze_source_config"):
        live_manager.prepare_execution({a: loaded[a], prefix: loaded[b]}, fabric_pipeline_run_id=prefix)
    assert live_manager._sql.fetch_one(
        "SELECT pipeline_run_id FROM control.pipeline_run WHERE orchestrator_run_id = :id", {"id": prefix},
    ) is None


def test_manifest_table_and_group_replay_require_exact_payload(live_manager, config, spark):
    """Exercise all three SQL replay gates using evidence from one completed public run."""
    class Orders(JdbcReader):
        def snapshot(self, table_name):
            return spark.sql("SELECT timestamp '2026-01-01 00:00:00' AS updated_at, 1L AS order_id")

    reader = Orders(spark, url="jdbc:test", username="user", password="fixture")
    specs = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    prepared = live_manager.prepare_execution(specs)
    outcome = run_bronze_group(live_manager, prepared, resolve_reader=lambda _: reader)
    assert outcome.status == "SUCCEEDED", outcome.to_json()
    result, = outcome.run_results
    table, = prepared.executions
    manifest = result.manifest
    changed = manifest.model_copy(update={"delta_version": 42})
    changed_result = result.model_copy(update={"manifest": changed})
    changed_group = outcome.model_copy(update={"run_results": (changed_result,)})

    def record_manifest(value):
        live_manager.record_bronze_manifest_result(table, value)

    run = {"run": prepared.pipeline_run_id}
    for relation, column, record, value, conflict, message in (
        ("source_to_bronze_manifest", "payload_hash", record_manifest, manifest, changed, "manifest"),
        ("source_to_bronze_run", "result_payload_hash", live_manager.record_bronze_run_result,
         result, changed_result, "terminal-result"),
        ("pipeline_run", "result_payload_hash", live_manager.record_execution_group_result,
         outcome, changed_group, "execution-group"),
    ):
        query = f"SELECT result_json, {column} AS digest FROM control.{relation} WHERE pipeline_run_id = :run"
        original = live_manager._sql.fetch_one(query, run)
        assert original["result_json"] == value.to_json()
        record(type(value).from_json(value.to_json()))
        with pytest.raises(Exception, match=f"Conflicting {message} replay"):
            record(conflict)
        assert live_manager._sql.fetch_one(query, run) == original

        # Simulate a row stored by a pre-cutover deployment, including its original SQL hash.
        legacy = value.to_json().replace('"bronze_target":', '"bronze_relation_ref":')
        if relation != "source_to_bronze_manifest":
            legacy = legacy.replace('"source_ref":', '"source_object_ref":')
        live_manager._sql.execute(f"""
            DECLARE @old nvarchar(max) = :legacy;
            UPDATE control.{relation}
            SET result_json = @old, {column} = CONVERT(char(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @old)), 2)
            WHERE pipeline_run_id = :run
        """, run | {"legacy": legacy})
        with pytest.raises(Exception, match=f"Conflicting {message} replay"):
            record(value)
        assert live_manager._sql.fetch_one(query, run)["result_json"] == legacy

    events = live_manager._sql.fetch_all("""
        SELECT event_type, COUNT(*) AS total FROM control.source_to_bronze_audit_event
        WHERE pipeline_run_id = :run AND event_type IN ('BRONZE_MANIFEST_RECORDED', 'BRONZE_RUN_TERMINAL')
        GROUP BY event_type
    """, run)
    assert {row["event_type"]: row["total"] for row in events} == {
        "BRONZE_MANIFEST_RECORDED": 1, "BRONZE_RUN_TERMINAL": 1,
    }
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config).row_version == 1
    assert spark.table(config).count() == 1


def test_load_prepared_execution_after_metadata_changes(live_manager, config):
    features = BronzeFeatures(schema_enabled=False, data_quality=False, staging_root="/tmp/frozen")
    specs = live_manager.load_configurations(source_to_bronze_config_ids=[config], features=features)
    original, = live_manager.prepare_execution(specs).executions
    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config
        SET source_ref = N'changed_orders', bronze_target = N'changed_target'
        WHERE source_to_bronze_config_id = :id
    """, {"id": config})
    changed = live_manager.load_configurations(source_to_bronze_config_ids=[config], features=features)
    later, = live_manager.prepare_execution(changed).executions
    assert later.execution_spec.source_ref == "changed_orders"
    live_manager._sql.execute("""
        UPDATE metadata.source_to_bronze_config SET enabled = 0 WHERE source_to_bronze_config_id = :id
    """, {"id": config})

    child = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", os.environ["EFB_TEST_CONTROL_SQL"],
        sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
    )
    for expected in (original, later):
        row = live_manager._sql.fetch_one("""
            SELECT source_ref, read_mode, execution_spec_json FROM control.source_to_bronze_run
            WHERE pipeline_run_id = :run AND source_to_bronze_config_id = :id
        """, {"run": expected.pipeline_run_id, "id": config})
        frozen = json.loads(row["execution_spec_json"])
        assert row["source_ref"] == frozen["source_ref"] == expected.execution_spec.source_ref
        assert row["read_mode"] == frozen["read_mode"] == expected.execution_spec.read_mode
        assert frozen["reader_options"] == expected.execution_spec.reader_options
        restored = child.load_prepared_execution(expected.pipeline_run_id, config)
        assert restored == expected
        assert restored.to_json() == expected.to_json()
    with pytest.raises(LookupError):
        child.load_prepared_execution(original.pipeline_run_id, "missing")
    with pytest.raises(LookupError):
        child.load_prepared_execution("missing", config)
    child.start_table(
        pipeline_run_id=original.pipeline_run_id, source_to_bronze_config_id=config, requires_checkpoint=True,
    )


@pytest.mark.parametrize("sql_profile", ["common", "company"], indirect=True)
def test_child_binds_restored_table_in_new_spark_session(live_manager, config, spark, sql_profile):
    from enterprise_fabric_framework.orchestration.bronze import (
        bind_bronze_table, preflight_bronze_group, run_bronze_table,
    )
    from enterprise_fabric_framework.producer.writers import SparkDeltaCommitEvidenceResolver

    url = os.environ.get("LOCAL_POSTGRES_JDBC_URL")
    if not url or os.environ.get("EFB_TEST_POSTGRES") != "1":
        pytest.skip("requires the isolated PostgreSQL fixture")
    user = os.environ["LOCAL_POSTGRES_JDBC_USERNAME"]
    password = os.environ["LOCAL_POSTGRES_JDBC_PASSWORD"]
    driver = {"driver": "org.postgresql.Driver"}
    source = f"public.{config}"
    spark.range(1, 3).write.jdbc(url, source, properties={**driver, "user": user, "password": password})
    group = live_manager.prepare_execution({config: dict(
        source_reader="orders_jdbc", source_ref=source, bronze_target=config, bronze_writer="delta_event_log@1",
        read_mode="INCREMENTAL", reader_options=dict(cursor_policy="NUMERIC", cursor_column="id", initial_value=0),
        schema_policy=dict(schema_ref="orders", mode="STRICT", columns=[
            dict(name="id", data_type="bigint", nullable=True),
        ]),
        quality_rules=[dict(rule_id="key", capability_ref="not_null@1", rule_order=0, column_names=["id"])],
        reconciliation_rules=[dict(rule_id="balance", capability_ref="row_count_balance@1", rule_order=0)],
    )})

    def resolver(session):
        return SourceReaderResolver({
            "orders_jdbc": lambda: JdbcReader(session, url=url, username=user, password=password, options=driver),
        })

    parent, failures = preflight_bronze_group(group, resolve_reader=resolver(spark).resolve)
    assert not failures
    child = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", os.environ["EFB_TEST_CONTROL_SQL"],
        sql_statements_directory=sql_profile,
    )
    session = spark.newSession()
    # Exercise an append to an existing Delta table with identifiable commit metadata.
    session.sql(f"CREATE TABLE {config} (id BIGINT) USING DELTA")
    execution = child.load_prepared_execution(group.pipeline_run_id, config)
    components = bind_bronze_table(
        execution, resolve_reader=resolver(session).resolve,
        commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
    )
    assert components.reader is not parent[config].reader
    result = run_bronze_table(child, execution, components)
    with pytest.raises(RuntimeError, match=config):
        finalize_bronze_group(live_manager, group.pipeline_run_id)
    child.record_bronze_run_result(result)
    finalizer = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", os.environ["EFB_TEST_CONTROL_SQL"], sql_statements_directory=sql_profile,
    )
    completed = finalize_bronze_group(finalizer, group.pipeline_run_id)
    assert completed.run_results == (result,)
    assert finalize_bronze_group(finalizer, group.pipeline_run_id) == completed
    if sql_profile != COMMON_SQL_STATEMENTS_DIRECTORY:
        assert _company_audit_ids(finalizer, group.pipeline_run_id) == (config,)
    assert result.status == "SUCCEEDED", result.to_json()
    assert result.schema_validation.passed and result.quality.evaluated_rows == 2
    assert result.reconciliation.status == "PASSED"
    assert result.manifest.delta_version == 1
    assert session.table(config).count() == 2
    assert child.fetch_source_checkpoint(source_to_bronze_config_id=config).row_version == 1


def _company_audit_ids(manager, run):
    rows = manager._sql.fetch_all("""
        SELECT a.source_to_bronze_config_id AS id, a.payload_hash, p.result_payload_hash
        FROM control.source_to_bronze_audit_event a
        JOIN control.pipeline_run p ON p.pipeline_run_id = a.pipeline_run_id
        WHERE a.pipeline_run_id = :run AND a.event_type = N'COMPANY_GROUP_FINALIZED'
        ORDER BY a.source_to_bronze_config_id
    """, {"run": run})
    assert all(row["payload_hash"] == row["result_payload_hash"] for row in rows)
    return tuple(row["id"] for row in rows)


@pytest.mark.parametrize("sql_profile", ["common", "company"], indirect=True)
def test_group_requires_exact_persisted_terminal_results(live_manager, config, sql_profile):
    peer = config + "_peer"
    live_manager._sql.execute("""
        INSERT metadata.source_to_bronze_config (
            source_to_bronze_config_id, source_to_bronze_config_name, source_ref, source_reader,
            read_mode, bronze_target, bronze_writer
        ) VALUES (:id, :id, N'orders', N'orders_jdbc', N'FULL', :id, N'delta_event_log@1')
    """, {"id": peer})
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[peer, config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    run = live_manager.prepare_execution(loaded).pipeline_run_id
    live_manager.start_table(
        pipeline_run_id=run, source_to_bronze_config_id=config, requires_checkpoint=True,
    )

    def group(*results):
        return ExecutionGroupResult(
            pipeline_run_id=run, status=execution_group_status(results), run_results=results,
        )

    def parent():
        return live_manager._sql.fetch_one("""
            SELECT status, result_json, result_payload_hash FROM control.pipeline_run WHERE pipeline_run_id = :run
        """, {"run": run})

    success = ProducerRunResult(pipeline_run_id=run, source_to_bronze_config_id=config, status="SUCCEEDED")
    with pytest.raises(Exception, match=config):
        live_manager.record_execution_group_result(group(success))
    with pytest.raises(RuntimeError, match=config):
        live_manager.load_table_results(run)
    failed = ProducerRunResult(
        pipeline_run_id=run, source_to_bronze_config_id=config, status="FAILED",
        error=BronzeRunError(code="READ_FAILED", stage="READ_SOURCE"),
    )
    deferred = ProducerRunResult(
        pipeline_run_id=run, source_to_bronze_config_id=peer, status="DEFERRED",
        error=BronzeRunError(code="CANCELLED", stage="START_TABLE"),
    )
    live_manager.record_bronze_run_result(failed)
    with pytest.raises(RuntimeError, match=peer):
        live_manager.load_table_results(run)
    with pytest.raises(Exception, match=peer):
        live_manager.record_execution_group_result(group(failed, deferred))
    live_manager.record_bronze_run_result(deferred)

    extra = deferred.model_copy(update={"source_to_bronze_config_id": "extra"})
    altered = failed.model_copy(update={"evidence_refs": ("changed",)})
    correct = group(failed, deferred)
    for invalid, key in (
        (group(failed), peer),
        (group(failed, deferred, extra), "extra"),
        (group(altered, deferred), config),
        (correct.model_copy(update={"run_results": (failed, failed, deferred)}), config),
        (correct.model_copy(update={"status": ExecutionGroupStatus.SUCCEEDED}), run),
    ):
        with pytest.raises(Exception, match=key):
            live_manager.record_execution_group_result(invalid)
    assert parent() == {"status": "PREPARED", "result_json": None, "result_payload_hash": None}

    assert live_manager.load_table_results(run) == (failed, deferred)
    if sql_profile != COMMON_SQL_STATEMENTS_DIRECTORY:
        class FailingCompanyManager(LocalDevSqlBronzeControlPlaneManager):
            def write_list(self, statement, data):
                return (*super().write_list(statement, data), SqlCommand(
                    "THROW 51999, 'Company audit unavailable.', 1;", {},
                ))

        failing = FailingCompanyManager(os.environ["EFB_TEST_CONTROL_SQL"], sql_statements_directory=sql_profile)
        with pytest.raises(Exception, match="Company audit unavailable"):
            finalize_bronze_group(failing, run)
        assert parent() == {"status": "PREPARED", "result_json": None, "result_payload_hash": None}
        assert _company_audit_ids(live_manager, run) == ()

    live_manager.record_execution_group_result(group(deferred, failed))
    original = parent()
    assert original["result_json"] == correct.to_json()
    assert finalize_bronze_group(live_manager, run) == correct
    assert parent() == original
    if sql_profile != COMMON_SQL_STATEMENTS_DIRECTORY:
        assert _company_audit_ids(live_manager, run) == (config, peer)


def test_split_frozen_capture_and_replay(live_manager, spark, checked_postgres, postgres_source, monkeypatch):
    from examples.source_to_bronze.postgresql_multi_activity.prepare import prepare
    from examples.source_to_bronze.postgresql_multi_activity.read_source import read_source
    from examples.source_to_bronze.postgresql_multi_activity.publish_bronze import publish_bronze_activity
    from examples.source_to_bronze.postgresql_multi_activity.validate_schema import validate_schema_activity
    from examples.source_to_bronze.postgresql_multi_activity.finalize_table import finalize_table
    from examples.source_to_bronze.postgresql_multi_activity.finalize_group import finalize_group

    config, source, root = checked_postgres
    url, properties = postgres_source
    group = prepare(source_to_bronze_config_ids=[config],
                    features=BronzeFeatures(staging_root=root, data_quality=False, reconciliation=False))
    run = group["pipeline_run_id"]
    monkeypatch.setenv("ENABLE_SCHEMA", "false")
    capture = read_source(run, config)
    ref = capture["batch_ref"]
    execution = live_manager.load_prepared_execution(run, config)
    for load in (live_manager.load_schema_result, live_manager.load_quality_result,
                 live_manager.load_bronze_manifest, live_manager.load_reconciliation_result):
        assert load(execution, batch_ref=ref) is None
        with pytest.raises(LookupError):
            load(execution, batch_ref="batch://" + "b" * 64)
    with pytest.raises(RuntimeError, match="Schema"):
        publish_bronze_activity(run, config, ref)
    with pytest.raises(RuntimeError, match="Missing terminal"):
        finalize_group(run)

    # Neither a changed source nor a later Delta commit may affect the approved batch.
    extra = spark.sql("SELECT 3L AS id, 'later' AS label")
    extra.write.jdbc(url, source, mode="append", properties=properties)
    extra.write.format("delta").mode("append").save(capture["staging_path"])
    assert validate_schema_activity(run, config, ref)["status"] == "PASSED"
    for _ in range(2):
        assert publish_bronze_activity(run, config, ref)["published_rows"] == 2
    assert spark.table(config).selectExpr("count(*) = 2 AND max(id) = 2").first()[0]
    for _ in range(2):
        assert finalize_table(run, config, ref)["status"] == "SUCCEEDED"
        assert finalize_group(run)["status"] == "SUCCEEDED"
    assert live_manager.load_reconciliation_result(execution, batch_ref=ref).status == "SKIPPED"
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config).row_version == 1
    with pytest.raises(RuntimeError, match="no longer running"):
        publish_bronze_activity(run, config, ref)


def test_split_full_continues_after_table_failure(live_manager, spark, checked_postgres):
    from examples.source_to_bronze.postgresql_multi_activity.run_local import run_local

    config, source, root = checked_postgres
    ids = [config + "_a", config + "_b"]
    for table, relation in zip(ids, [source + "_missing", source], strict=True):
        live_manager._sql.execute("""
            INSERT metadata.source_to_bronze_config (
                source_to_bronze_config_id, source_to_bronze_config_name, source_ref, source_reader,
                read_mode, bronze_target, bronze_writer, reader_options_json
            ) VALUES (:id, :id, :source, N'local_postgres_jdbc', N'FULL', :id, N'delta_event_log@1', N'{}')
        """, {"id": table, "source": relation})
    summary = run_local(source_to_bronze_config_ids=ids, mode="in-process", features=BronzeFeatures(
        schema_enabled=False, data_quality=False, reconciliation=False, staging_root=root,
    ))
    assert summary["status"] == "PARTIAL_FAILURE"
    failed, succeeded = live_manager.load_table_results(summary["pipeline_run_id"])
    assert failed.status == "FAILED" and failed.manifest is None
    assert succeeded.status == "SUCCEEDED" and succeeded.manifest.published_rows == 2
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=ids[1]) is None


def _checked_config(manager, config):
    manager._sql.execute("""
        INSERT metadata.source_to_bronze_schema_policy (
            source_to_bronze_config_id, schema_ref, schema_mode, schema_columns_json
        ) VALUES (:id, N'orders', N'STRICT', N'[{"name":"order_id","data_type":"bigint","nullable":true}]');
        INSERT metadata.source_to_bronze_dq_rule (
            source_to_bronze_config_id, rule_id, rule_order, capability_ref, column_names_json, severity, failure_action
        ) VALUES (:id, N'required', 0, N'not_null@1', N'["order_id"]', N'CRITICAL', N'FAIL');
    """, {"id": config})


@pytest.mark.parametrize("stage", ["schema", "quality"])
@pytest.mark.parametrize("started", [False, True])
def test_checks_require_capture(live_manager, config, stage, started):
    from enterprise_fabric_framework.quality import QualityRunResult
    from enterprise_fabric_framework.schema import SchemaValidationResult

    _checked_config(live_manager, config)
    specs = live_manager.load_configurations(source_to_bronze_config_ids=[config])
    run = live_manager.prepare_execution(specs).pipeline_run_id
    key = dict(pipeline_run_id=run, source_to_bronze_config_id=config)
    if started:
        live_manager.start_table(**key, requires_checkpoint=True)
    with pytest.raises(Exception, match="capture"):
        if stage == "schema":
            live_manager.record_schema_result(SchemaValidationResult(
                **key, schema_ref="orders", status="PASSED", actual_columns=(),
            ))
        else:
            live_manager.record_quality_result(QualityRunResult(
                **key, overall_status="PASSED", rule_results=(), evaluated_rows=0, accepted_rows=0,
            ))


def test_schema_commit_requires_frozen_reference(live_manager, config):
    from enterprise_fabric_framework.schema import SchemaValidationResult

    _checked_config(live_manager, config)
    call = _prepare(live_manager, config, 0, features=BronzeFeatures(data_quality=False))
    key = dict(pipeline_run_id=call["pipeline_run_id"], source_to_bronze_config_id=config)
    result = SchemaValidationResult(**key, schema_ref="orders", status="PASSED", actual_columns=())
    with pytest.raises(Exception, match="schema|Schema"):
        live_manager.record_schema_result(result.model_copy(update={"schema_ref": "ORDERS"}))
    live_manager.record_schema_result(result)
    # An existing row written by an older SQL profile must not qualify for commit.
    live_manager._sql.execute("""
        UPDATE control.source_to_bronze_schema_result SET schema_ref=N'ORDERS'
        WHERE pipeline_run_id=:run
    """, {"run": call["pipeline_run_id"]})
    with pytest.raises(Exception, match="Checkpoint requires"):
        live_manager.commit_checkpoint(**call)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


def test_missing_quality_rule_cannot_be_reused(live_manager, config):
    from enterprise_fabric_framework.quality import QualityRunResult

    _checked_config(live_manager, config)
    call = _prepare(live_manager, config, 0, features=BronzeFeatures(schema_enabled=False))
    with pytest.raises(Exception, match="rule"):
        live_manager.record_quality_result(QualityRunResult(
            pipeline_run_id=call["pipeline_run_id"], source_to_bronze_config_id=config,
            overall_status="PASSED", rule_results=(), evaluated_rows=0, accepted_rows=0,
        ))


def test_committed_checkpoint_rejects_stale_failure(live_manager, config, monkeypatch):
    from examples.source_to_bronze.postgresql_multi_activity import finalize_table

    monkeypatch.setattr(finalize_table, "control_plane", lambda: live_manager)
    call = _prepare(live_manager, config, 0)
    live_manager.commit_checkpoint(**call)
    with pytest.raises(Exception, match="committed"):
        finalize_table.finalize_table(call["pipeline_run_id"], config,
                                      error=BronzeRunError(code="READ_SOURCE_FAILED", stage="READ_SOURCE"))
    assert finalize_table.finalize_table(**call)["status"] == "SUCCEEDED"
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config).row_version == 1


@pytest.mark.parametrize("failure", ["lost_commit_response", "manifest_write"])
def test_delivery_response_faults(live_manager, checked_postgres, spark, monkeypatch, failure):
    from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import ingest_postgresql
    from examples.source_to_bronze.postgresql_multi_activity.run_local import run_local

    config, _, root = checked_postgres
    args = dict(execution_group_id=None, source_to_bronze_config_ids=[config],
                features=BronzeFeatures(schema_enabled=False, data_quality=False, staging_root=root))
    cls = type(live_manager)
    commit = cls.commit_checkpoint

    def lose_response(self, **kwargs):
        commit(self, **kwargs)
        raise ConnectionError("response lost after commit")

    appended = None

    def fail_record(self, execution, manifest):
        nonlocal appended
        appended = manifest
        raise ConnectionError("manifest not recorded")

    if failure == "lost_commit_response":
        monkeypatch.setattr(cls, "commit_checkpoint", lose_response)
        outcome = ingest_postgresql(**args)
        assert outcome.status == "SUCCEEDED"
        assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config).row_version == 1
    else:
        monkeypatch.setattr(cls, "record_bronze_manifest_result", fail_record)
        group = run_local(mode="in-process", **args)
        result, = live_manager.load_table_results(group["pipeline_run_id"])
        assert result.status == "FAILED" and result.error.stage == "RECORD_MANIFEST"
        assert result.manifest.batch_ref == result.source_read.batch_ref
        assert result.manifest.published_rows == result.source_read.selected_rows == 2
        assert result.manifest == appended
        if result.manifest.commit_evidence_status == "AVAILABLE":
            assert result.manifest.delta_version == spark.sql(f"DESCRIBE HISTORY {config} LIMIT 1").first().version
        else:
            assert result.manifest.commit_evidence_status == "UNAVAILABLE" and result.manifest.delta_version is None
        assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
    assert spark.table(config).count() == 2


def test_checkpoint_confirmation_is_batch_specific(live_manager, config):
    call = _prepare(live_manager, config, 0)
    assert not live_manager.checkpoint_committed(**call)
    live_manager.commit_checkpoint(**call)
    live_manager.commit_checkpoint(**_prepare(live_manager, config, 1, candidate_id=2))
    assert live_manager.checkpoint_committed(**call)
    with pytest.raises(LookupError):
        live_manager.checkpoint_committed(**(call | {"batch_ref": call["batch_ref"].upper()}))


def test_sql_rejects_inconsistent_reconciliation_rules(live_manager, config):
    from enterprise_fabric_framework.reconciliation import ReconciliationRuleResult

    live_manager._sql.execute("""
        INSERT metadata.source_to_bronze_reconciliation_rule (
            source_to_bronze_config_id, rule_id, rule_order, capability_ref, severity, failure_action
        ) VALUES (:id, N'balance', 0, N'row_count_balance@1', N'CRITICAL', N'FAIL')
    """, {"id": config})
    call = _prepare(live_manager, config, 0, record_publication=False)
    execution = live_manager.load_prepared_execution(call["pipeline_run_id"], config)
    live_manager.record_bronze_manifest_result(execution, BronzeManifestResult(
        **call, bronze_target=config, completion_state="COMPLETE", selected_rows=2, published_rows=1,
    ))
    failed = ReconciliationRuleResult(rule_id="balance", passed=False, expected_rows=2, actual_rows=1)
    for details in ((), (failed,)):
        with pytest.raises(Exception, match="rule"):
            live_manager.record_reconciliation_result(ReconciliationResult(
                pipeline_run_id=call["pipeline_run_id"], source_to_bronze_config_id=config, status="PASSED",
                rule_results=details,
            ), batch_ref=call["batch_ref"])
    with pytest.raises(Exception, match="Checkpoint requires"):
        live_manager.commit_checkpoint(**call)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


def test_split_manifest_error_process_handoff(live_manager, config, postgres_source):
    from examples.source_to_bronze.postgresql_multi_activity import run_local

    call = _prepare(live_manager, config, 0, record_publication=False)
    manifest = BronzeManifestResult(
        **call, bronze_target=config, completion_state="COMPLETE", selected_rows=2, published_rows=2,
    )
    error = BronzeRunError(stage="RECORD_MANIFEST", code="RECORD_MANIFEST_FAILED")
    result = run_local._child(run_local.finalize_table, **call, error=error, unconfirmed_manifest=manifest)
    assert result["status"] == "FAILED"
    table, = live_manager.load_table_results(call["pipeline_run_id"])
    assert table.manifest == manifest and table.error == error
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None
