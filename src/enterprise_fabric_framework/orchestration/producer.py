"""Execution-group orchestration through the single producer runtime."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone

from enterprise_fabric_framework.producer_api import (
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupResult,
    ExecutionGroupStatus,
    ExecutionCoordinator,
    ExecutionResultHandler,
    ProducerRunResult,
    PreparedExecutionGroup,
    PreparedBronzeExecution,
    ProducerExecutionSpec,
    SourceCaptureMode,
    SourceCursor,
    SourceBoundaryConflictError,
    LeaseConflictError,
    Lease,
)
from enterprise_fabric_framework.producer.runtime import (
    ProducerRuntime, ProducerRuntimeError, validate_worker_id,
)
from enterprise_fabric_framework.producer.capture import CaptureMethodResolver
from enterprise_fabric_framework.producer.readers import SourceReader
from enterprise_fabric_framework.producer.writers import BronzeWriterResolver, DeltaCommitEvidenceResolver
from enterprise_fabric_framework.quality import QualityEvaluatorResolver
from enterprise_fabric_framework.reconciliation import ReconciliationEvaluatorResolver
from enterprise_fabric_framework.schema import SchemaValidator

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ProducerExecutionDependencies:
    """Data components for per-table composition, independent of control-plane services."""

    source_readers: Mapping[str, SourceReader]
    schema_validator: SchemaValidator
    quality_evaluator_resolver: QualityEvaluatorResolver
    bronze_writer_resolver: BronzeWriterResolver
    reconciliation_evaluator_resolver: ReconciliationEvaluatorResolver
    capture_method_resolver: CaptureMethodResolver
    commit_evidence_resolver: DeltaCommitEvidenceResolver | None = None


def build_runtime(
    config: ProducerExecutionSpec,
    dependencies: ProducerExecutionDependencies,
) -> ProducerRuntime:
    """Resolve one table's concrete components; never create Spark sessions or query control SQL."""

    def require_supported(reference: str, supported: frozenset[str]) -> None:
        if reference not in supported:
            raise ProducerRuntimeError(
                "UNSUPPORTED_CAPABILITY", "VALIDATE_CAPABILITIES", retryable=False,
            )

    if config.source_reader_name not in dependencies.source_readers:
        raise ProducerRuntimeError("UNKNOWN_SOURCE_READER", "VALIDATE_CAPABILITIES", retryable=False)
    require_supported(config.capture_method_ref, dependencies.capture_method_resolver.supported_refs)
    require_supported(config.bronze_writer_ref, dependencies.bronze_writer_resolver.supported_refs)
    for rule in config.quality_rules:
        require_supported(rule.capability_ref, dependencies.quality_evaluator_resolver.supported_refs)
    for rule in config.reconciliation_rules:
        require_supported(
            rule.capability_ref, dependencies.reconciliation_evaluator_resolver.supported_refs,
        )
    capture_method = dependencies.capture_method_resolver.resolve(config.capture_method_ref)
    if capture_method.capture_mode is not config.capture_mode:
        raise ProducerRuntimeError("CAPTURE_MODE_MISMATCH", "VALIDATE_CAPABILITIES", retryable=False)
    return ProducerRuntime(
        execution_spec=config,
        reader=dependencies.source_readers[config.source_reader_name],
        capture_method=capture_method,
        writer=dependencies.bronze_writer_resolver.resolve(config.bronze_writer_ref),
        schema_validator=dependencies.schema_validator,
        quality_evaluator=dependencies.quality_evaluator_resolver.resolve(config.quality_rules),
        reconciliation_evaluator=dependencies.reconciliation_evaluator_resolver.resolve(
            config.reconciliation_rules,
        ),
        commit_evidence_resolver=dependencies.commit_evidence_resolver,
    )


class ProducerExecutionGroupRunner:
    """Attempt every prepared Bronze run independently through ``ProducerRuntime``."""

    def __init__(
        self,
        execution_coordinator: ExecutionCoordinator,
        result_handler: ExecutionResultHandler,
        runtime_builder: Callable[[ProducerExecutionSpec], ProducerRuntime],
        *,
        lease_renewal_interval_seconds: float = 120.0,
    ) -> None:
        self._execution_coordinator = execution_coordinator
        self._result_handler = result_handler
        self._runtime_builder = runtime_builder
        self._lease_renewal_interval_seconds = lease_renewal_interval_seconds

    def run(
        self,
        execution_group: PreparedExecutionGroup,
        *,
        worker_id: str,
    ) -> ExecutionGroupResult:
        worker_id = validate_worker_id(worker_id)

        results: list[ProducerRunResult] = []
        for execution in execution_group.executions:
            config_id = execution.source_to_bronze_config_id
            try:
                result = self.run_execution(execution, worker_id=worker_id)
            except Exception:
                # Runtime implementations should return failures. This final isolation boundary
                # keeps an extension bug on one table from suppressing later table attempts.
                LOGGER.exception("Unhandled producer runtime failure for %s", config_id)
                result = ProducerRunResult(
                    pipeline_run_id=execution.pipeline_run_id,
                    source_to_bronze_config_id=config_id,
                    worker_id=worker_id,
                    status=BronzeRunStatus.FAILED,
                    error=BronzeRunError(
                        code="RUNTIME_UNHANDLED_FAILURE",
                        stage="EXECUTE_RUN",
                        retryable=True,
                    ),
                )
                try:
                    self._result_handler.handle_run_result(result, execution)
                except Exception:
                    LOGGER.exception(
                        "Could not persist isolated failure for %s",
                        config_id,
                    )
            if (
                result.pipeline_run_id != execution.pipeline_run_id
                or result.source_to_bronze_config_id != config_id
                or result.worker_id != worker_id
            ):
                result = ProducerRunResult(
                    pipeline_run_id=execution.pipeline_run_id,
                    source_to_bronze_config_id=config_id,
                    worker_id=worker_id,
                    status=BronzeRunStatus.FAILED,
                    error=BronzeRunError(
                        code="RUN_RESULT_IDENTITY_MISMATCH",
                        stage="EXECUTE_RUN",
                        retryable=False,
                    ),
                )
                try:
                    self._result_handler.handle_run_result(result, execution)
                except Exception:
                    LOGGER.exception(
                        "Could not route identity failure for %s",
                        config_id,
                    )
            results.append(result)

        group_result = ExecutionGroupResult(
            pipeline_run_id=execution_group.pipeline_run_id,
            worker_id=worker_id,
            status=_group_status(results),
            run_results=tuple(results),
        )
        self._execution_coordinator.record_execution_group_result(group_result)
        return group_result


    def run_execution(
        self,
        execution: PreparedBronzeExecution,
        *,
        worker_id: str,
    ) -> ProducerRunResult:
        """Coordinate one table, passing all control-derived data explicitly to runtime."""

        worker_id = validate_worker_id(worker_id)
        run_started_at = datetime.now(timezone.utc)
        manager = self._execution_coordinator
        leases: tuple[Lease, ...] = ()
        heartbeat: _LeaseHeartbeat | None = None
        result: ProducerRunResult | None = None
        stage = "BUILD_RUNTIME"
        try:
            runtime = self._runtime_builder(execution.execution_spec)
            stage = "CLAIM"
            leases = manager.claim_bronze_run(execution, worker_id)
            heartbeat = _LeaseHeartbeat(
                manager, leases, interval_seconds=self._lease_renewal_interval_seconds,
            )
            heartbeat.start()

            def check_ownership() -> None:
                if leases:
                    manager.renew_leases(leases)
                    manager.validate_leases(leases)
                heartbeat.raise_if_failed()

            stage = "LOAD_CURSOR"
            check_ownership()
            cursor = (
                manager.load_source_cursor(execution, leases)
                if execution.execution_spec.capture_mode is SourceCaptureMode.WATERMARK
                else SourceCursor()
            )
            stage = "RESOLVE_BOUNDARY"
            boundary = runtime.prepare_source_boundary(
                execution,
                cursor=cursor,
                run_started_at=run_started_at,
            )
            resolved_spec = execution.execution_spec.model_copy(update={"boundary": boundary})
            execution = execution.model_copy(update={"execution_spec": resolved_spec})
            boundary = manager.resolve_source_boundary(execution, cursor, boundary)
            # The saved boundary may pin an earlier incomplete attempt of this same Run.
            resolved_spec = execution.execution_spec.model_copy(update={"boundary": boundary})
            execution = execution.model_copy(update={"execution_spec": resolved_spec})

            stage = "BUILD_COMMIT_METADATA"
            user_metadata = manager.build_commit_metadata(execution)
            if user_metadata is not None and not isinstance(user_metadata, str):
                raise TypeError("commit metadata must be a string or None")
            def before_publish() -> None:
                try:
                    check_ownership()
                except LeaseConflictError as error:
                    # Data execution handles an opaque check failure; this layer owns deferral.
                    raise ProducerRuntimeError(
                        "LEASE_CONFLICT", "VALIDATE_FENCING", retryable=True,
                    ) from error

            stage = "EXECUTE_RUN"
            result = runtime.run(
                execution=execution,
                worker_id=worker_id,
                source_boundary=boundary,
                user_metadata=user_metadata,
                before_publish=before_publish if leases else None,
            )
            if (result.pipeline_run_id != execution.pipeline_run_id
                    or result.source_to_bronze_config_id != execution.source_to_bronze_config_id
                    or result.worker_id != worker_id):
                result = None
                raise ProducerRuntimeError("RUN_RESULT_IDENTITY_MISMATCH", stage, retryable=False)
            if (result.manifest is None and result.error is not None
                    and result.error.code == "LEASE_CONFLICT"):
                result = result.model_copy(update={"status": BronzeRunStatus.DEFERRED})
            if result.manifest is not None:
                stage = "RECORD_MANIFEST"
                manager.record_bronze_manifest_result(execution, result.manifest)
            if result.status in (BronzeRunStatus.SUCCEEDED, BronzeRunStatus.SUCCEEDED_WITH_WARNINGS):
                stage = "VALIDATE_FENCING"
                check_ownership()
                if execution.execution_spec.capture_mode is SourceCaptureMode.WATERMARK:
                    stage = "ADVANCE_CURSOR"
                    if result.manifest is None or result.reconciliation is None:
                        raise ValueError("cursor advancement requires publication and reconciliation")
                    manager.advance_source_cursor(
                        execution, cursor, boundary, result.manifest, result.reconciliation, leases,
                    )
                elif result.reconciliation is not None:
                    stage = "RECORD_RECONCILIATION"
                    manager.record_reconciliation_result(result.reconciliation)
        except LeaseConflictError:
            published = result is not None and result.manifest is not None
            result = _failed_result(
                execution, worker_id, result,
                code="LEASE_LOST_AFTER_PUBLICATION" if published else "LEASE_CONFLICT",
                stage=stage, retryable=not published,
                status=BronzeRunStatus.FAILED if published else BronzeRunStatus.DEFERRED,
            )
        except SourceBoundaryConflictError:
            result = _failed_result(
                execution, worker_id, result, code="STALE_SOURCE_BOUNDARY",
                stage="RESOLVE_BOUNDARY", retryable=False,
            )
        except ProducerRuntimeError as error:
            published = result is not None and result.manifest is not None
            result = _failed_result(
                execution, worker_id, result, code=error.code, stage=error.stage,
                retryable=error.retryable and not published,
            )
        except Exception:
            LOGGER.exception("Bronze control failed at %s for %s", stage, execution.pipeline_run_id)
            published = result is not None and result.manifest is not None
            result = _failed_result(
                execution, worker_id, result, code=f"{stage}_FAILED", stage=stage,
                retryable=not published and stage in {
                    "CLAIM", "LOAD_CURSOR", "RESOLVE_BOUNDARY", "BUILD_COMMIT_METADATA",
                },
            )
        finally:
            if heartbeat is not None:
                heartbeat.stop()
            if leases:
                try:
                    manager.release_leases(leases)
                except Exception:
                    LOGGER.exception("Could not release leases for %s", execution.pipeline_run_id)
        assert result is not None
        try:
            self._result_handler.handle_run_result(result, execution)
        except Exception:
            LOGGER.exception("Could not persist result for %s", execution.pipeline_run_id)
            result = _failed_result(
                execution, worker_id, result, code="RESULT_PERSISTENCE_FAILED",
                stage="PERSIST_RESULT", retryable=False,
            )
        return result


def _failed_result(
    execution: PreparedBronzeExecution,
    worker_id: str,
    result: ProducerRunResult | None,
    *,
    code: str,
    stage: str,
    retryable: bool,
    status: BronzeRunStatus = BronzeRunStatus.FAILED,
) -> ProducerRunResult:
    error = BronzeRunError(code=code, stage=stage, retryable=retryable)
    if result is not None:
        return result.model_copy(update={"status": status, "error": error})
    return ProducerRunResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        worker_id=worker_id, status=status, error=error,
    )


def _group_status(results: list[ProducerRunResult]) -> ExecutionGroupStatus:
    if any(result.status is BronzeRunStatus.FAILED for result in results):
        return ExecutionGroupStatus.PARTIAL_FAILURE
    if any(result.status is BronzeRunStatus.DEFERRED for result in results):
        return ExecutionGroupStatus.DEFERRED
    if any(
        result.status is BronzeRunStatus.SUCCEEDED_WITH_WARNINGS for result in results
    ):
        return ExecutionGroupStatus.SUCCEEDED_WITH_WARNINGS
    return ExecutionGroupStatus.SUCCEEDED


class _LeaseHeartbeat:
    """Keep long Spark stages fenced without exposing control access to components."""

    def __init__(
        self,
        execution_coordinator: ExecutionCoordinator,
        leases: tuple[Lease, ...],
        *,
        interval_seconds: float,
    ) -> None:
        self._execution_coordinator = execution_coordinator
        self._leases = leases
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._failure: BaseException | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if not self._leases or self._interval_seconds <= 0:
            return
        self._thread = threading.Thread(
            target=self._run,
            name=f"bronze-lease-{self._leases[0].owner_run_id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=min(self._interval_seconds + 1.0, 5.0))

    def raise_if_failed(
        self,
        *,
        stage: str = "VALIDATE_FENCING",
        retryable: bool = True,
    ) -> None:
        if self._failure is not None:
            raise ProducerRuntimeError(
                "LEASE_RENEWAL_FAILED",
                stage,
                retryable=retryable,
            ) from self._failure

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            try:
                self._execution_coordinator.renew_leases(self._leases)
            except BaseException as error:
                self._failure = error
                self._stop.set()
                return


__all__ = ["ProducerExecutionDependencies", "ProducerExecutionGroupRunner", "build_runtime"]
