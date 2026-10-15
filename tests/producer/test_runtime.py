from __future__ import annotations

from dataclasses import dataclass
import json

import pytest

from enterprise_fabric_framework.control_plane import BronzeControlPlaneManager, LeaseConflictError
from enterprise_fabric_framework.control_plane.leases import Lease
from enterprise_fabric_framework.producer.capture import (
    CaptureMethodResolver,
    DefaultCaptureMethodResolver,
    WatermarkCapture,
)
from enterprise_fabric_framework.producer.readers import (
    SourceReader,
    SourceReadResult,
)
from enterprise_fabric_framework.producer.readers import (
    SourceReadEvidence as InternalSourceReadEvidence,
)
from functools import partial

from enterprise_fabric_framework.orchestration import (
    ProducerExecutionDependencies, ProducerExecutionGroupRunner, build_runtime,
)
from enterprise_fabric_framework.producer_api import (
    BronzeRunStatus,
    CommitEvidenceStatus,
    ManifestCompletionState,
    ProducerRunResult,
    SourceCaptureMode,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    SourceCursor,
    SourceReadEvidence,
)
from enterprise_fabric_framework.producer.writers import (
    BronzeWriter,
    BronzeWriterResolver,
    DeltaCommitEvidence,
    DeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import (
    DataQualityEvaluator,
    DataQualityStatus,
    QualityEvaluation,
    QualityEvaluatorResolver,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import (
    ReconciliationEvaluator,
    ReconciliationEvaluatorResolver,
    ReconciliationResult,
    ReconciliationRuleResult,
    ReconciliationStatus,
)
from enterprise_fabric_framework.schema import (
    SchemaValidationResult,
    SchemaValidationStatus,
    SchemaValidator,
)
from tests.helpers import execution_template, prepared_execution


class _DataFrame:
    def __init__(self, on_count=None) -> None:
        self.persisted = False
        self.unpersisted = False
        self.on_count = on_count

    def persist(self):
        self.persisted = True
        return self

    def unpersist(self, *, blocking: bool) -> None:
        self.unpersisted = not blocking

    def count(self) -> int:
        if self.on_count is not None:
            self.on_count()
        return 12


class _Reader(SourceReader):
    def __init__(self, dataframe: _DataFrame, plan) -> None:
        self._dataframe = dataframe
        self._plan = plan
        self.request = None
        self.read_count = 0

    def read(self, request):
        self.read_count += 1
        self.request = request
        return SourceReadResult(
            dataframe=self._dataframe,
            evidence=InternalSourceReadEvidence(
                source_object=request.plan.source_object,
                capture_mode=request.plan.capture_mode,
                boundary=request.boundary,
            ),
        )


class _SchemaValidator(SchemaValidator):
    def __init__(self, plan) -> None:
        self._plan = plan

    def validate(self, dataframe, policy, *, run_id):
        return SchemaValidationResult(
            pipeline_run_id=run_id,
            schema_ref=policy.schema_ref,
            status=SchemaValidationStatus.PASSED,
            actual_columns=policy.columns,
        )


class _QualityEvaluator(DataQualityEvaluator):
    def __init__(
        self,
        dataframe: _DataFrame,
        *,
        status: DataQualityStatus,
        quarantine: bool,
    ) -> None:
        self._dataframe = dataframe
        self._status = status
        self._quarantine = quarantine

    def evaluate(self, dataframe, *, run_id):
        return QualityEvaluation(
            valid_dataframe=self._dataframe,
            quarantine_dataframe=object() if self._quarantine else None,
            result=QualityRunResult(
                pipeline_run_id=run_id,
                overall_status=self._status,
                rule_results=(),
                evaluated_rows=12,
                accepted_rows=11 if self._quarantine else 12,
                quarantined_rows=1 if self._quarantine else 0,
            ),
        )


class _Writer(BronzeWriter):
    def __init__(self, plan, *, output_rows: int = 12) -> None:
        self.requests = []

    def write(self, request):
        self.requests.append(request)


class _Reconciler(ReconciliationEvaluator):
    def __init__(self, *, passed: bool) -> None:
        self._passed = passed

    def evaluate(self, evidence, *, run_id):
        return ReconciliationResult(
            pipeline_run_id=run_id,
            passed=self._passed,
            status=(ReconciliationStatus.PASSED if self._passed else ReconciliationStatus.FAILED),
            rule_results=(
                ReconciliationRuleResult(
                    rule_id="source-target-count",
                    passed=self._passed,
                    expected_rows=evidence.input_rows,
                    actual_rows=evidence.output_rows,
                ),
            ),
        )


class _QualityResolver(QualityEvaluatorResolver):
    def __init__(self, evaluator: _QualityEvaluator, events: list[str]) -> None:
        self.evaluator = evaluator
        self._events = events
        self.resolve_count = 0

    @property
    def supported_refs(self) -> frozenset[str]:
        return frozenset({"not_null@1"})

    def resolve(self, rules) -> DataQualityEvaluator:
        self._events.append("resolve-quality")
        self.resolve_count += 1
        return self.evaluator


class _WriterResolver(BronzeWriterResolver):
    def __init__(self, writer: _Writer, events: list[str]) -> None:
        self.writer = writer
        self._events = events
        self.resolve_count = 0

    @property
    def supported_refs(self) -> frozenset[str]:
        return frozenset({"delta_event_log@1"})

    def resolve(self, capability_ref: str) -> BronzeWriter:
        self._events.append("resolve-writer")
        self.resolve_count += 1
        return self.writer


class _ReconciliationResolver(ReconciliationEvaluatorResolver):
    def __init__(self, evaluator: _Reconciler, events: list[str]) -> None:
        self.evaluator = evaluator
        self._events = events
        self.resolve_count = 0

    @property
    def supported_refs(self) -> frozenset[str]:
        return frozenset({"row_count_balance@1"})

    def resolve(self, rules) -> ReconciliationEvaluator:
        self._events.append("resolve-reconciliation")
        self.resolve_count += 1
        return self.evaluator


class _Resolvers:
    def __init__(
        self,
        plan,
        dataframe: _DataFrame,
        events: list[str],
        *,
        quality_status: DataQualityStatus = DataQualityStatus.PASSED,
        quarantine: bool = False,
        reconciliation_passed: bool = True,
    ) -> None:
        reader = _Reader(dataframe, plan)
        self.schema = _SchemaValidator(plan)
        quality = _QualityEvaluator(
            dataframe,
            status=quality_status,
            quarantine=quarantine,
        )
        writer = _Writer(plan, output_rows=12 if reconciliation_passed else 11)
        reconciler = _Reconciler(passed=reconciliation_passed)
        self.source_reader = reader
        self.quality = _QualityResolver(quality, events)
        self.writer = _WriterResolver(writer, events)
        self.reconciliation = _ReconciliationResolver(reconciler, events)


@dataclass
class _Manager(BronzeControlPlaneManager):
    plan: object

    def __post_init__(self) -> None:
        BronzeControlPlaneManager.__init__(self)
        self.events: list[str] = []
        self.results: list[ProducerRunResult] = []
        self.lease = Lease(
            resource_key="cursor:producer-101",
            lease_id="lease-42",
            owner_run_id="pipeline-42",
            owner_id="worker-1",
            fencing_token=3,
            expires_at="2026-09-29T01:00:00Z",
        )

    def load_configurations(self, execution_group_id=None, *, source_to_bronze_config_ids=None):
        return {self.plan.source_to_bronze_config_id: prepared_execution(self.plan).execution_spec}

    def prepare_execution(
        self, configurations, *, execution_group_id=None, config_source="inline",
        verbose=True, save_snapshot=True, source_reader_names=None,
    ):
        return PreparedExecutionGroup(
            pipeline_run_id=self.plan.pipeline_run_id,
            execution_group_id=execution_group_id,
            config_source=config_source,
            executions=tuple(PreparedBronzeExecution(
                pipeline_run_id=self.plan.pipeline_run_id,
                source_to_bronze_config_id=config_id,
                execution_spec=config,
            ) for config_id, config in configurations.items()),
        )

    def claim_bronze_run(self, execution, worker_id):
        self.events.append("claim")
        return (self.lease,) if execution.execution_spec.lease_resource_keys else ()

    def load_source_cursor(self, execution, leases):
        self.events.append("load-cursor")
        cursor = self.plan.cursor
        return SourceCursor(
            cursor_schema_ref=cursor.cursor_schema_ref,
            cursor_payload=cursor.cursor_payload,
            row_version=cursor.row_version,
        )

    def resolve_source_boundary(self, execution, cursor, boundary):
        self.events.append("boundary")
        return boundary

    def record_schema_result(self, result):
        self.events.append("schema")
        self.schema_result = result

    def record_quality_result(self, result):
        self.events.append("quality")

    def renew_leases(self, leases):
        self.events.append("renew")

    def validate_leases(self, leases):
        self.events.append("fence")

    def record_bronze_manifest_result(self, execution, result):
        self.events.append("manifest")

    def record_reconciliation_result(self, result):
        self.events.append("reconciliation")

    def advance_source_cursor(
        self,
        execution,
        cursor,
        boundary,
        manifest,
        reconciliation_result,
        leases,
    ):
        self.events.append("cursor")

    def record_bronze_run_result(self, result):
        self.events.append("terminal")
        self.results.append(result)

    def record_execution_group_result(self, result):
        self.events.append("group")

    def release_leases(self, leases):
        self.events.append("release")


class _CaptureResolver(CaptureMethodResolver):
    def __init__(self, methods):
        self.methods = methods
        self.calls = []
        self.default = DefaultCaptureMethodResolver()

    @property
    def supported_refs(self):
        return self.default.supported_refs | frozenset(self.methods)

    def resolve(self, reference):
        self.calls.append(reference)
        if reference in self.methods:
            return self.methods[reference]
        return self.default.resolve(reference)


@pytest.mark.parametrize(
    ("reference", "error_code"),
    [
        ("missing@1", "UNSUPPORTED_CAPABILITY"),
        ("company_watermark@1", "CAPTURE_MODE_MISMATCH"),
    ],
)
def test_capture_reference_errors_fail_before_claim_and_source_read(reference, error_code):
    plan = execution_template()
    plan.capture_method_ref = reference
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    capture_resolver = _CaptureResolver({"company_watermark@1": WatermarkCapture()})
    result = _runtime(manager, resolvers, capture_method_resolver=capture_resolver).run_execution(
        prepared_execution(plan),
        worker_id="worker-1",
    )
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == error_code
    assert result.error.stage == "VALIDATE_CAPABILITIES"
    assert result.error.retryable is False
    assert manager.events == ["terminal"]
    assert resolvers.source_reader.read_count == 0
    assert resolvers.writer.writer.requests == []


def _runtime(
    manager: BronzeControlPlaneManager,
    resolvers: _Resolvers,
    *,
    capture_method_resolver=None,
    commit_evidence_resolver=None,
) -> ProducerExecutionGroupRunner:
    dependencies = ProducerExecutionDependencies(
        capture_method_resolver=capture_method_resolver or DefaultCaptureMethodResolver(),
        source_readers={"partner_share": resolvers.source_reader},
        schema_validator=resolvers.schema,
        quality_evaluator_resolver=resolvers.quality,
        bronze_writer_resolver=resolvers.writer,
        reconciliation_evaluator_resolver=resolvers.reconciliation,
        commit_evidence_resolver=commit_evidence_resolver,
    )
    return ProducerExecutionGroupRunner(
        execution_coordinator=manager, result_handler=manager.result_handler,
        runtime_builder=partial(build_runtime, dependencies=dependencies),
        lease_renewal_interval_seconds=0,
    )


def test_runtime_runs_the_full_capture_success_path_without_cursor_state() -> None:
    plan = execution_template()
    dataframe = _DataFrame()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, dataframe, manager.events)
    runtime = _runtime(manager, resolvers)

    result = runtime.run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert result.manifest is not None
    assert result.manifest.delta_version is None
    assert result.manifest.published_rows == 12
    assert result.manifest.rejected_rows == 0
    assert result.source_read == SourceReadEvidence(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        source_object_ref="share.crm.customer",
        capture_mode=SourceCaptureMode.FULL,
        boundary=plan.boundary,
        selected_rows=12,
    )
    assert manager.events == [
        "resolve-writer",
        "resolve-quality",
        "resolve-reconciliation",
        "claim",
        "boundary",
        "manifest",
        "reconciliation",
        "schema",
        "quality",
        "reconciliation",
        "terminal",
    ]
    assert resolvers.source_reader.read_count == 1
    assert resolvers.quality.resolve_count == 1
    assert resolvers.writer.resolve_count == 1
    assert resolvers.reconciliation.resolve_count == 1
    assert dataframe.persisted and dataframe.unpersisted
    assert manager.schema_result == result.schema_validation


@pytest.mark.parametrize("worker_id", ["", "  ", "x" * 81, None, 7])
def test_invalid_worker_id_is_rejected_before_claim_or_state_mutation(worker_id) -> None:
    plan = execution_template()
    manager = _Manager(plan)
    runtime = _runtime(manager, _Resolvers(plan, _DataFrame(), manager.events))

    with pytest.raises(ValueError, match="worker_id"):
        runtime.run_execution(prepared_execution(plan), worker_id=worker_id)

    assert manager.events == []


def test_runtime_watermark_capture_loads_and_advances_cursor() -> None:
    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = _Manager(plan)
    result = _runtime(manager, _Resolvers(plan, _DataFrame(), manager.events)).run_execution(
        prepared_execution(plan), worker_id="worker-1"
    )

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert "load-cursor" in manager.events
    assert "cursor" in manager.events
    assert manager.events.count("renew") == 3
    assert manager.events.count("fence") == 3


def test_commit_metadata_is_opt_in_and_unique_for_each_append_invocation() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    manager._commit_metadata_enabled = True
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    runtime = _runtime(manager, resolvers)
    execution = prepared_execution(plan)
    first = runtime.run_execution(execution, worker_id="worker-1")
    second = runtime.run_execution(execution, worker_id="worker-1")

    metadata = [item.user_metadata for item in resolvers.writer.writer.requests]
    markers = [json.loads(item)["operation_marker"] for item in metadata]
    assert first.status is second.status is BronzeRunStatus.SUCCEEDED
    assert len(resolvers.writer.writer.requests) == 2
    assert metadata[0] is not None and metadata[1] is not None
    assert markers[0] != markers[1]
    metadata_objects = [json.loads(item) for item in metadata]
    assert all(item["pipeline_run_id"] == plan.pipeline_run_id for item in metadata_objects)
    assert all(
        item["source_to_bronze_config_id"] == plan.source_to_bronze_config_id
        for item in metadata_objects
    )
    assert all(
        "bronze_run_id" not in item and "delivery_id" not in item for item in metadata_objects
    )
    assert first.manifest.commit_evidence_status is CommitEvidenceStatus.UNAVAILABLE


def test_exact_commit_evidence_is_optional_and_lookup_failure_does_not_reappend() -> None:
    class EvidenceResolver(DeltaCommitEvidenceResolver):
        def resolve(self, dataframe, target_table, user_metadata):
            self.calls.append((target_table, user_metadata))
            return DeltaCommitEvidence(delta_version=27)

        def __init__(self):
            self.calls = []

    plan = execution_template()
    manager = _Manager(plan)
    manager._commit_metadata_enabled = True
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    evidence = EvidenceResolver()

    result = _runtime(
        manager,
        resolvers,
        commit_evidence_resolver=evidence,
    ).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert result.manifest.commit_evidence_status is CommitEvidenceStatus.AVAILABLE
    assert result.manifest.delta_version == 27
    assert result.manifest.target_commit_ref == "delta://bronze.crm_customer_v1#27"
    assert len(evidence.calls) == len(resolvers.writer.writer.requests) == 1

    class MissingEvidence(DeltaCommitEvidenceResolver):
        def resolve(self, dataframe, target_table, user_metadata):
            raise LookupError("history is unavailable")

    manager = _Manager(plan)
    manager._commit_metadata_enabled = True
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    result = _runtime(
        manager,
        resolvers,
        commit_evidence_resolver=MissingEvidence(),
    ).run_execution(prepared_execution(plan), worker_id="worker-1")
    assert result.status is BronzeRunStatus.SUCCEEDED
    assert result.manifest.commit_evidence_status is CommitEvidenceStatus.UNAVAILABLE
    assert result.manifest.delta_version is None
    assert len(resolvers.writer.writer.requests) == 1


def test_schema_failure_is_recorded_before_stopping_the_delivery() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    class RejectSchema(_SchemaValidator):
        def validate(self, dataframe, policy, *, run_id):
            return SchemaValidationResult(
                pipeline_run_id=run_id,
                schema_ref=policy.schema_ref,
                status=SchemaValidationStatus.FAILED,
                actual_columns=(),
                detail="required columns are missing",
            )

    resolvers.schema = RejectSchema(plan)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "SCHEMA_VALIDATION_FAILED"
    assert manager.schema_result == result.schema_validation
    assert manager.schema_result.status is SchemaValidationStatus.FAILED
    assert manager.events[-2:] == ["schema", "terminal"]
    assert manager.events.index("boundary") < manager.events.index("schema")
    assert "quality" not in manager.events
    assert "manifest" not in manager.events
    assert "cursor" not in manager.events


def test_post_publication_audit_persistence_failure_is_reported_without_reappend() -> None:
    class UnavailableAuditManager(_Manager):
        def record_schema_result(self, result):
            raise RuntimeError("company audit database unavailable")

    plan = execution_template()
    manager = UnavailableAuditManager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.code == "RESULT_PERSISTENCE_FAILED"
    assert result.error.stage == "PERSIST_RESULT"
    assert result.error.retryable is False
    assert result.manifest is not None
    assert len(resolvers.writer.writer.requests) == 1
    assert "manifest" in manager.events
    assert "cursor" not in manager.events
    assert "release" not in manager.events
    assert "terminal" not in manager.events


def test_manifest_persistence_failure_preserves_successful_append_without_retry_promise() -> None:
    class UnavailableManifestManager(_Manager):
        def record_bronze_manifest_result(self, execution, result):
            self.events.append("manifest")
            raise RuntimeError("manifest store unavailable")

    plan = execution_template()
    manager = UnavailableManifestManager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.stage == "RECORD_MANIFEST"
    assert result.error.retryable is False
    assert result.manifest is not None
    assert result.manifest.completion_state is ManifestCompletionState.COMPLETE
    assert len(resolvers.writer.writer.requests) == 1


@pytest.mark.parametrize(
    "override",
    [
        {"pipeline_run_id": "another-run"},
        {"source_to_bronze_config_id": "another-config"},
        {"schema_ref": "schema.other@1"},
    ],
)
def test_schema_identity_mismatch_is_rejected_before_persisting(override) -> None:
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    class WrongSchema(_SchemaValidator):
        def validate(self, dataframe, policy, *, run_id):
            result = super().validate(dataframe, policy, run_id=run_id)
            return result.model_copy(update=override)

    resolvers.schema = WrongSchema(plan)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.error.code == "SCHEMA_EVIDENCE_IDENTITY_MISMATCH"
    assert "schema" not in manager.events
    assert "manifest" not in manager.events


def test_quality_identity_mismatch_is_rejected_before_publication() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    class WrongConfigQuality(_QualityEvaluator):
        def evaluate(self, dataframe, *, run_id):
            evaluation = super().evaluate(dataframe, run_id=run_id)
            return QualityEvaluation(
                valid_dataframe=evaluation.valid_dataframe,
                quarantine_dataframe=evaluation.quarantine_dataframe,
                result=evaluation.result.model_copy(
                    update={"source_to_bronze_config_id": "another-config"}
                ),
            )

    resolvers.quality.evaluator = WrongConfigQuality(
        _DataFrame(), status=DataQualityStatus.PASSED, quarantine=False
    )
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.error.code == "QUALITY_EVIDENCE_IDENTITY_MISMATCH"
    assert "quality" not in manager.events
    assert resolvers.writer.writer.requests == []


def test_reconciliation_identity_mismatch_does_not_advance_cursor() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    class WrongConfigReconciler(_Reconciler):
        def evaluate(self, evidence, *, run_id):
            result = super().evaluate(evidence, run_id=run_id)
            return result.model_copy(update={"source_to_bronze_config_id": "another-config"})

    resolvers.reconciliation.evaluator = WrongConfigReconciler(passed=True)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.error.code == "RECONCILIATION_EVIDENCE_IDENTITY_MISMATCH"
    assert "cursor" not in manager.events
    assert len(resolvers.writer.writer.requests) == 1


def test_reconciliation_failure_records_evidence_but_does_not_advance_cursor() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    runtime = _runtime(
        manager,
        _Resolvers(plan, _DataFrame(), manager.events, reconciliation_passed=False),
    )

    result = runtime.run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.code == "RECONCILIATION_CRITICAL_FAILURE"
    assert "reconciliation" in manager.events
    assert "cursor" not in manager.events
    assert manager.events[-5:] == ["manifest", "schema", "quality", "reconciliation", "terminal"]


def test_quality_warning_publishes_and_returns_warning_status() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    runtime = _runtime(
        manager,
        _Resolvers(
            plan,
            _DataFrame(),
            manager.events,
            quality_status=DataQualityStatus.WARNING,
        ),
    )

    result = runtime.run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.SUCCEEDED_WITH_WARNINGS
    assert "manifest" in manager.events


def test_critical_quality_failure_stops_before_publication() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    runtime = _runtime(
        manager,
        _Resolvers(
            plan,
            _DataFrame(),
            manager.events,
            quality_status=DataQualityStatus.FAILED,
        ),
    )

    result = runtime.run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None and result.error.code == "QUALITY_CRITICAL_FAILURE"
    assert "quality" in manager.events
    assert "manifest" not in manager.events


def test_unknown_quality_counts_use_spark_dataframe_evidence() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    class MissingQualityCounts(_QualityEvaluator):
        def evaluate(self, dataframe, *, run_id):
            evaluation = super().evaluate(dataframe, run_id=run_id)
            return QualityEvaluation(
                valid_dataframe=evaluation.valid_dataframe,
                quarantine_dataframe=evaluation.quarantine_dataframe,
                result=evaluation.result.model_copy(
                    update={
                        "evaluated_rows": None,
                        "accepted_rows": None,
                        "quarantined_rows": None,
                    }
                ),
            )

    resolvers.quality.evaluator = MissingQualityCounts(
        _DataFrame(), status=DataQualityStatus.PASSED, quarantine=False
    )
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert result.manifest.selected_rows == 12
    assert result.manifest.published_rows == 12
    assert result.manifest.rejected_rows == 0


def test_invalid_lease_fencing_blocks_append_and_cursor_advance() -> None:
    class InvalidFenceManager(_Manager):
        def __post_init__(self) -> None:
            super().__post_init__()
            self.validation_count = 0

        def validate_leases(self, leases):
            super().validate_leases(leases)
            self.validation_count += 1
            if self.validation_count == 2:
                raise RuntimeError("stale fencing token")

    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = InvalidFenceManager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None and result.error.stage == "VALIDATE_FENCING"
    assert resolvers.source_reader.request is not None
    assert resolvers.writer.writer.requests == []
    assert "manifest" not in manager.events
    assert "cursor" not in manager.events


@pytest.mark.parametrize("loss_stage", ["count", "metadata"])
def test_lease_loss_during_count_or_metadata_preparation_blocks_append(loss_stage) -> None:
    class LeaseLostDuringPreparation(_Manager):
        def __post_init__(self) -> None:
            super().__post_init__()
            self.lost = False

        def validate_leases(self, leases):
            super().validate_leases(leases)
            if self.lost:
                raise LeaseConflictError("lease was lost during preparation")

        def build_commit_metadata(self, execution):
            if loss_stage == "metadata":
                self.lost = True
            return super().build_commit_metadata(execution)

    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = LeaseLostDuringPreparation(plan)
    manager._commit_metadata_enabled = True
    dataframe = _DataFrame(on_count=lambda: setattr(manager, "lost", True))
    resolvers = _Resolvers(plan, dataframe, manager.events)

    if loss_stage == "count":

        class MissingQualityCounts(_QualityEvaluator):
            def evaluate(self, dataframe, *, run_id):
                evaluation = super().evaluate(dataframe, run_id=run_id)
                return QualityEvaluation(
                    valid_dataframe=evaluation.valid_dataframe,
                    quarantine_dataframe=evaluation.quarantine_dataframe,
                    result=evaluation.result.model_copy(
                        update={
                            "evaluated_rows": None,
                            "accepted_rows": None,
                            "quarantined_rows": None,
                        }
                    ),
                )

        resolvers.quality.evaluator = MissingQualityCounts(
            dataframe,
            status=DataQualityStatus.PASSED,
            quarantine=False,
        )

    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.DEFERRED
    assert result.error is not None and result.error.stage == "VALIDATE_FENCING"
    assert resolvers.writer.writer.requests == []
    assert "manifest" not in manager.events
    assert "cursor" not in manager.events


def test_lease_loss_after_publication_is_not_deferred_or_retryable() -> None:
    class LeaseLostManager(_Manager):
        def __post_init__(self) -> None:
            super().__post_init__()
            self.validation_count = 0

        def validate_leases(self, leases):
            super().validate_leases(leases)
            self.validation_count += 1
            if self.validation_count == 3:
                raise LeaseConflictError("lease replaced after append")

    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = LeaseLostManager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.code == "LEASE_LOST_AFTER_PUBLICATION"
    assert result.error.stage == "VALIDATE_FENCING"
    assert result.error.retryable is False
    assert result.manifest is not None
    assert len(resolvers.writer.writer.requests) == 1
    assert "cursor" not in manager.events


def test_bronze_quarantine_is_rejected_before_publication() -> None:
    plan = execution_template()
    manager = _Manager(plan)
    runtime = _runtime(
        manager,
        _Resolvers(plan, _DataFrame(), manager.events, quarantine=True),
    )

    result = runtime.run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None and result.error.code == "BRONZE_QUARANTINE_UNSUPPORTED"
    assert "manifest" not in manager.events


def test_lease_conflict_returns_deferred_without_reading() -> None:
    plan = execution_template()

    class Manager(_Manager):
        def claim_bronze_run(self, execution, worker_id):
            self.events.append("claim")
            raise LeaseConflictError("busy")

    manager = Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")

    assert result.status is BronzeRunStatus.DEFERRED
    assert result.error is not None and result.error.code == "LEASE_CONFLICT"
    assert resolvers.source_reader.request is None
    assert manager.events == [
        "resolve-writer", "resolve-quality", "resolve-reconciliation", "claim", "terminal",
    ]


def test_cursor_compare_and_swap_failure_is_sanitized() -> None:
    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)

    class Manager(_Manager):
        def advance_source_cursor(
            self, execution, cursor, boundary, manifest, reconciliation_result, leases
        ):
            self.events.append("cursor")
            raise RuntimeError("SQL text that must not enter evidence")

    manager = Manager(plan)
    result = _runtime(manager, _Resolvers(plan, _DataFrame(), manager.events)).run_execution(
        prepared_execution(plan), worker_id="worker-1"
    )

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.code == "ADVANCE_CURSOR_FAILED"
    assert result.error.evidence_ref is None


def test_unsupported_capability_fails_before_claim_or_resolution() -> None:
    original = execution_template()
    execution = prepared_execution(original)
    execution = execution.model_copy(
        update={
            "execution_spec": execution.execution_spec.model_copy(
                update={"source_reader_name": "unregistered"}
            )
        }
    )
    manager = _Manager(original)
    resolvers = _Resolvers(original, _DataFrame(), manager.events)

    result = _runtime(manager, resolvers).run_execution(execution, worker_id="worker-1")

    assert result.status is BronzeRunStatus.FAILED
    assert result.error is not None
    assert result.error.code == "UNKNOWN_SOURCE_READER"
    assert result.error.stage == "VALIDATE_CAPABILITIES"
    assert result.error.retryable is False
    assert manager.events == ["terminal"]
    assert resolvers.source_reader.read_count == 0
    assert resolvers.quality.resolve_count == 0
    assert resolvers.writer.resolve_count == 0
    assert resolvers.reconciliation.resolve_count == 0


def test_source_read_failure_is_retryable_and_releases_the_lease() -> None:
    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    def failed_read(request):
        raise ConnectionError("source is unavailable")

    resolvers.source_reader.read = failed_read
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "READ_SOURCE_FAILED"
    assert result.error.retryable is True
    assert manager.events[-2:] == ["release", "terminal"]
    assert resolvers.writer.writer.requests == []


def test_named_reader_instance_is_reused_for_multiple_tables():
    plan = execution_template()
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    runtime = _runtime(manager, resolvers)
    first = prepared_execution(plan)
    second = first.model_copy(update={"source_to_bronze_config_id": "producer-102"})
    second = second.model_copy(
        update={
            "execution_spec": second.execution_spec.model_copy(
                update={
                    "source_object_ref": "share.crm.orders",
                    "boundary": None,
                }
            )
        }
    )
    assert runtime.run_execution(first, worker_id="worker-1").status is BronzeRunStatus.SUCCEEDED
    assert runtime.run_execution(second, worker_id="worker-1").status is BronzeRunStatus.SUCCEEDED
    assert resolvers.source_reader.read_count == 2
    assert resolvers.source_reader.request.plan.source_object == "share.crm.orders"


@pytest.mark.parametrize("failure", ["metadata_unavailable", "changed_interval"])
def test_reader_boundary_preparation_failure_prevents_read_and_append(failure) -> None:
    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)

    def prepare(source_object, boundary):
        if failure == "metadata_unavailable":
            raise ConnectionError("provider unavailable")
        return boundary.model_copy(update={"upper_bound": "2026-09-03T00:00:00Z"})

    resolvers.source_reader.prepare_boundary = prepare
    result = _runtime(manager, resolvers).run_execution(prepared_execution(plan), worker_id="worker-1")
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.stage == "RESOLVE_BOUNDARY"
    assert resolvers.source_reader.request is None
    assert resolvers.writer.writer.requests == []
    assert manager.events[-2:] == ["release", "terminal"]


def test_outer_runner_renews_during_blocked_read_and_blocks_write_after_heartbeat_failure():
    import threading

    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    manager = _Manager(plan)
    resolvers = _Resolvers(plan, _DataFrame(), manager.events)
    failed_renewal = threading.Event()
    calls = 0

    def renew(leases):
        nonlocal calls
        calls += 1
        if calls == 2:
            failed_renewal.set()
            raise RuntimeError("renewal unavailable")

    manager.renew_leases = renew
    original_read = resolvers.source_reader.read

    def blocked_read(request):
        assert failed_renewal.wait(timeout=1), "heartbeat did not run during the source read"
        return original_read(request)

    resolvers.source_reader.read = blocked_read
    runner = _runtime(manager, resolvers)
    runner._lease_renewal_interval_seconds = 0.001
    result = runner.run_execution(prepared_execution(plan), worker_id="worker-1")
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "LEASE_RENEWAL_FAILED"
    assert not resolvers.writer.writer.requests
    assert "release" in manager.events
    assert "cursor" not in manager.events
    assert len(manager.results) == 1
