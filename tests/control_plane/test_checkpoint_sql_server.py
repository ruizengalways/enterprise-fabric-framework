"""Exercise the packaged SQL against a freshly initialized development control database."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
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
from enterprise_fabric_framework.producer.readers import CapturedBatch, ReadCapabilities, SourceReader, SourceReaderResolver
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
            source_ref, source_reader, read_mode, bronze_target, bronze_writer
        ) VALUES (
            :id, :id, N'orders', N'keyset_reader', N'keyset', :id, N'delta_event_log@1'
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


class _KeysetReader(SourceReader):
    """Bounded test source using a Spark DataFrame and a compound position."""

    def __init__(self, frame):
        self.frame = frame

    def validate_config(self, config, *, schema_policy):
        assert config.read_mode == "keyset"
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(self, config, *, position, started_at: datetime):
        if position is not None:
            assert position.schema_ref == "cursor.test_keyset@1"
        return ReadPlan(payload={"after": position.payload["key"] if position else None, "limit": 1})

    def read_batch(self, config, *, plan):
        from pyspark.sql import functions as F

        after = plan.payload["after"]
        frame = self.frame
        if after is not None:
            timestamp = F.col("updated_at")
            frame = frame.where(
                (timestamp > after["updated_at"])
                | ((timestamp == after["updated_at"]) & (F.col("order_id") > after["order_id"]))
            )
        selected = frame.orderBy("updated_at", "order_id").limit(plan.payload["limit"])
        last = selected.select("updated_at", "order_id").first()
        return CapturedBatch(
            selected,
            CursorPosition(schema_ref="cursor.test_keyset@1", payload={"key": last.asDict()}),
        )


def test_compound_reader_twice_through_public_spark_sql_path(live_manager, config, tmp_path):
    pytest.importorskip("pyspark")
    if not os.environ.get("EFB_TEST_SPARK_DELTA"):
        pytest.skip("EFB_TEST_SPARK_DELTA enables the local Spark/Delta round trip")
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2").config("spark.sql.warehouse.dir", str(tmp_path))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    try:
        reader = _KeysetReader(spark.createDataFrame([
            ("2026-12-12T10:00:00Z", 420), ("2026-12-12T10:00:00Z", 421),
        ], "updated_at string, order_id long"))
        loaded = live_manager.load_configurations(
            source_to_bronze_config_ids=[config],
            features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
        )
        resolver = SourceReaderResolver({"keyset_reader": lambda: reader})
        for version, order_id in enumerate((420, 421), start=1):
            result, = run_bronze_group(
                live_manager, live_manager.prepare_execution(loaded),
                resolve_reader=resolver.resolve,
            ).run_results
            assert result.status == "SUCCEEDED", result.to_json()
            assert result.manifest.published_rows == 1
            checkpoint = live_manager.fetch_source_checkpoint(source_to_bronze_config_id=config)
            assert checkpoint.row_version == version
            assert checkpoint.position.payload["key"]["order_id"] == order_id
        assert [row.order_id for row in spark.table(config).orderBy("order_id").collect()] == [420, 421]
    finally:
        spark.stop()
