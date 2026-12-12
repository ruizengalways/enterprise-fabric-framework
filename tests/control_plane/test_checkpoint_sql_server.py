"""Exercise the packaged SQL against a freshly initialized development control database."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
import os
from threading import Barrier
from uuid import uuid4

import pytest

from enterprise_fabric_framework.control_plane import (
    CheckpointVersionConflictError,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.orchestration.bronze import run_bronze_group
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    BronzeManifestResult,
    CursorPosition,
    ReadPlan,
)
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver
from enterprise_fabric_framework.reconciliation import ReconciliationResult


@pytest.fixture
def live_manager():
    connection = os.environ.get("EFB_TEST_CONTROL_SQL")
    if not connection:
        pytest.skip("EFB_TEST_CONTROL_SQL must point to a fresh development control database")
    return build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", connection, sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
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


def _prepare(live_manager, config, expected, *, candidate_id=1, passed=True, record_publication=True):
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    execution, = live_manager.prepare_execution(loaded).executions
    identity = {"pipeline_run_id": execution.pipeline_run_id, "source_to_bronze_config_id": config}
    live_manager.mark_bronze_run_running(**identity, requires_checkpoint=True)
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


def test_postgres_templates_through_entry_point(live_manager, spark, monkeypatch, tmp_path, caplog):
    """Requires an isolated PostgreSQL fixture with CREATE TABLE privileges."""
    from examples import ingest_postgresql_to_bronze as entry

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
    prefix = f"orders_{uuid4().hex}"
    source = f"public.{prefix}"
    spark.sql("""
        SELECT id AS order_id, timestamp '2026-01-01 00:00:00' AS updated_at
        FROM range(1, 5, 2)
    """).write.jdbc(url, source, properties=properties)
    spark.sql("""
        SELECT 9L AS event_id, timestamp '2026-01-01 00:00:00' AS changed_at
    """).write.jdbc(url, f"{source}_events", properties=properties)
    templates = {
        "events": {"cursor_policy": "COMPOSITE", "cursor_columns": ["changed_at", "event_id"],
                   "initial_value": ["2000-01-01T00:00:00Z", 0]},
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
        for result in outcome.run_results:
            name = result.source_to_bronze_config_id.removeprefix(prefix + "_")
            assert result.manifest.published_rows == expected[name]
            row = live_manager._sql.fetch_one("""
                SELECT staging_path, staging_delta_version, batch_ref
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

    run(1, events=1, full=2, ts=0, numeric=2, composite=1)
    spark.sql("SELECT 5L AS order_id, timestamp '2026-01-03 00:00:00' AS updated_at").write.jdbc(
        url, source, mode="append", properties=properties,
    )
    run(2, events=0, ts=2, numeric=1, composite=1)
    run(3, ts=0, numeric=0, composite=1)
    assert spark.sql(f"SELECT count(*) = 1 AND max(event_id) = 9 FROM {prefix}_events").first()[0]
    for name in ("numeric", "composite"):
        assert spark.sql(f"SELECT count(*) = 3 AND sum(order_id) = 9 FROM {prefix}_{name}").first()[0]


def test_staging_evidence_is_required_and_replay_safe(live_manager, config):
    root = "Files/_staging/source_to_bronze"
    loaded = live_manager.load_configurations(
        source_to_bronze_config_ids=[config],
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False, staging_root=root),
    )
    run = live_manager.prepare_execution(loaded).pipeline_run_id
    identity = {"pipeline_run_id": run, "source_to_bronze_config_id": config}
    live_manager.mark_bronze_run_running(**identity, requires_checkpoint=True)
    pinned = live_manager.pin_read_plan(**identity, plan=ReadPlan(payload={"limit": 1}), expected_row_version=0)
    candidate = CursorPosition(schema_ref="cursor.test_keyset@1", payload={"key": 1})
    capture = dict(**identity, batch_ref=pinned.batch_ref, next_position=candidate)
    with pytest.raises(Exception, match="Staging evidence"):
        live_manager.record_captured_batch(**capture)
    with pytest.raises(Exception, match="Staging evidence"):
        live_manager.record_captured_batch(**capture, staging_path="Files/wrong/", staging_delta_version=0)
    path = f"{root}/{config}/{run}/"
    for _ in range(2):
        live_manager.record_captured_batch(**capture, staging_path=path, staging_delta_version=0)
    with pytest.raises(Exception, match="Conflicting captured batch replay"):
        live_manager.record_captured_batch(**capture, staging_path=path, staging_delta_version=1)
    assert live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config) is None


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
