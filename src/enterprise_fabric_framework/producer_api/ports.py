"""Manager protocols consumed by producer execution and orchestration."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Literal, Protocol

from enterprise_fabric_framework.reconciliation import ReconciliationResult

from .contracts import (
    BronzeManifestResult,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    ProducerRunResult,
    SourceBoundary,
    SourceCursor,
    ExecutionGroupResult,
)


class Lease(Protocol):
    @property
    def resource_key(self) -> str: ...

    @property
    def lease_id(self) -> str: ...

    @property
    def owner_run_id(self) -> str: ...

    @property
    def owner_id(self) -> str: ...

    @property
    def fencing_token(self) -> int: ...

    @property
    def expires_at(self) -> str: ...


class ExecutionCoordinator(Protocol):
    """Own preparation and correctness-critical coordination for producer execution."""

    def load_configurations(
        self,
        execution_group_id: str | None = None,
        *,
        source_to_bronze_config_ids: Sequence[str] | None = None,
    ) -> Mapping[str, ProducerExecutionSpec]: ...

    def prepare_execution(
        self,
        configurations: Mapping[str, ProducerExecutionSpec | Mapping[str, object]],
        *,
        execution_group_id: str | None = None,
        config_source: Literal["control_table", "inline"] = "inline",
        verbose: bool = True,
        save_snapshot: bool = True,
        source_reader_names: frozenset[str] | None = None,
    ) -> PreparedExecutionGroup: ...

    def claim_bronze_run(
        self,
        execution: PreparedBronzeExecution,
        worker_id: str,
    ) -> tuple[Lease, ...]: ...

    def resolve_source_boundary(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
    ) -> SourceBoundary: ...

    def load_source_cursor(
        self, execution: PreparedBronzeExecution, leases: Sequence[Lease]
    ) -> SourceCursor: ...

    def validate_leases(self, leases: Sequence[Lease]) -> None: ...

    def renew_leases(self, leases: Sequence[Lease]) -> None: ...

    def record_bronze_manifest_result(
        self, execution: PreparedBronzeExecution, result: BronzeManifestResult
    ) -> None: ...

    def advance_source_cursor(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
        manifest: BronzeManifestResult,
        reconciliation_result: ReconciliationResult,
        leases: Sequence[Lease],
    ) -> None: ...

    def release_leases(self, leases: Sequence[Lease]) -> None: ...

    def build_commit_metadata(self, execution: PreparedBronzeExecution) -> str | None: ...

    def record_reconciliation_result(self, result: ReconciliationResult) -> None: ...

    def record_execution_group_result(self, result: ExecutionGroupResult) -> None: ...


class ExecutionResultHandler(Protocol):
    """Route complete producer results to storage, structured logs, or both."""

    def handle_run_result(
        self, result: ProducerRunResult, execution: PreparedBronzeExecution
    ) -> None: ...


class LeaseConflictError(RuntimeError):
    """The run could not claim every required fenced resource."""


class SourceBoundaryConflictError(RuntimeError):
    """A persisted boundary was captured against a different cursor version."""


__all__ = [
    "ExecutionCoordinator",
    "ExecutionResultHandler",
    "Lease",
    "LeaseConflictError",
    "SourceBoundaryConflictError",
]
