from __future__ import annotations

from enterprise_fabric_framework.orchestration import ProducerExecutionGroupRunner
from enterprise_fabric_framework.producer_api import (
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupStatus,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
)
from tests.helpers import execution_template, prepared_execution


class _GroupLoopRunner(ProducerExecutionGroupRunner):
    """Isolate the group loop; integration tests cover the real single-table coordination."""

    def run_execution(self, execution, *, worker_id):
        return self._runtime_builder(execution.execution_spec).run(execution, worker_id=worker_id)


class _Manager:
    def __init__(self) -> None:
        self.group_result = None
        self.run_results = []

    def record_execution_group_result(self, result) -> None:
        self.group_result = result

    def handle_run_result(self, result, execution) -> None:
        self.run_results.append(result)


class _Runtime:
    def __init__(self) -> None:
        self.attempts: list[str] = []
        self.calls = []

    def run(self, execution, *, worker_id):
        self.calls.append((execution, worker_id))
        self.attempts.append(execution.source_to_bronze_config_id)
        status = {
            "producer-1": BronzeRunStatus.SUCCEEDED,
            "producer-2": BronzeRunStatus.FAILED,
            "producer-3": BronzeRunStatus.SUCCEEDED_WITH_WARNINGS,
        }[execution.source_to_bronze_config_id]
        return ProducerRunResult(
            pipeline_run_id=execution.pipeline_run_id,
            source_to_bronze_config_id=execution.source_to_bronze_config_id,
            worker_id=worker_id,
            status=status,
            error=(
                BronzeRunError(code="TEST_FAILURE", stage="TEST")
                if status is BronzeRunStatus.FAILED
                else None
            ),
        )


def test_execution_group_continues_after_failure_and_aggregates_partial_failure() -> None:
    manager = _Manager()
    runtime = _Runtime()

    result = _GroupLoopRunner(
        manager,  # type: ignore[arg-type]
        manager,  # type: ignore[arg-type]
        lambda config: runtime,  # type: ignore[arg-type]
    ).run(_prepared_group(), worker_id="worker-1")

    assert runtime.attempts == ["producer-1", "producer-2", "producer-3"]
    assert all(worker == "worker-1" for _, worker in runtime.calls)
    assert result.status is ExecutionGroupStatus.PARTIAL_FAILURE
    assert manager.group_result == result


def test_group_rejects_invalid_worker_before_runtime_or_persistence() -> None:
    manager = _Manager()
    runtime = _Runtime()

    try:
        ProducerExecutionGroupRunner(
            manager,  # type: ignore[arg-type]
            manager,  # type: ignore[arg-type]
            lambda config: runtime,  # type: ignore[arg-type]
        ).run(_prepared_group(), worker_id="x" * 81)
    except ValueError as error:
        assert "worker_id" in str(error)
    else:
        raise AssertionError("invalid worker_id was accepted")

    assert runtime.calls == []
    assert manager.group_result is None


def test_deferred_only_incomplete_group_stays_retryable() -> None:
    manager = _Manager()

    class Runtime:
        def run(self, execution, *, worker_id):
            return ProducerRunResult(
            pipeline_run_id=execution.pipeline_run_id,
            source_to_bronze_config_id=execution.source_to_bronze_config_id,
            worker_id=worker_id,
                status=BronzeRunStatus.DEFERRED
            if execution.source_to_bronze_config_id == "producer-2"
                else BronzeRunStatus.SUCCEEDED,
                error=BronzeRunError(code="LEASE_CONFLICT", stage="CLAIM", retryable=True)
            if execution.source_to_bronze_config_id == "producer-2"
                else None,
            )

    result = _GroupLoopRunner(
        manager,  # type: ignore[arg-type]
        manager,  # type: ignore[arg-type]
        lambda config: Runtime(),  # type: ignore[arg-type]
    ).run(_prepared_group(), worker_id="worker-1")

    assert result.status is ExecutionGroupStatus.DEFERRED


def test_unhandled_runtime_error_is_routed_and_does_not_stop_group() -> None:
    manager = _Manager()

    class Runtime:
        def __init__(self) -> None:
            self.attempts = []

        def run(self, execution, *, worker_id):
            self.attempts.append(execution.source_to_bronze_config_id)
            if execution.source_to_bronze_config_id == "producer-1":
                raise RuntimeError("unexpected extension failure")
            return ProducerRunResult(
                pipeline_run_id=execution.pipeline_run_id,
                source_to_bronze_config_id=execution.source_to_bronze_config_id,
                worker_id=worker_id,
                status=BronzeRunStatus.SUCCEEDED,
            )

    runtime = Runtime()
    result = _GroupLoopRunner(
        manager,  # type: ignore[arg-type]
        manager,  # type: ignore[arg-type]
        lambda config: runtime,  # type: ignore[arg-type]
    ).run(_prepared_group(), worker_id="worker-1")

    assert runtime.attempts == ["producer-1", "producer-2", "producer-3"]
    assert result.run_results[0].error.code == "RUNTIME_UNHANDLED_FAILURE"
    assert manager.run_results == [result.run_results[0]]
    assert result.status is ExecutionGroupStatus.PARTIAL_FAILURE


def _prepared_group() -> PreparedExecutionGroup:
    plan = execution_template()
    base = prepared_execution(plan)
    executions = tuple(
        PreparedBronzeExecution(
            pipeline_run_id="pipeline-42",
            source_to_bronze_config_id=f"producer-{index}",
            execution_spec=base.execution_spec,
        )
        for index in range(1, 4)
    )
    return PreparedExecutionGroup(
        execution_group_id="crm_daily",
        pipeline_run_id="pipeline-42",
        executions=executions,
    )
