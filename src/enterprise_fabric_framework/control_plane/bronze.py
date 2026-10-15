"""Storage-independent Source-to-Bronze control-plane manager."""

from __future__ import annotations

from abc import abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from uuid import uuid4
from typing import Literal

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.reconciliation import ReconciliationResult
from enterprise_fabric_framework.producer_api import (
    BronzeManifestResult,
    ExecutionGroupResult,
    ExecutionResultHandler,
    ProducerRunResult,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    SourceBoundary,
    SourceCursor,
    Lease,
)
from .base import ControlPlaneManager


@dataclass(frozen=True, slots=True)
class BronzePersistencePolicy:
    """Choose whether post-run diagnostic evidence is persisted in detail."""

    persist_diagnostic_evidence: bool = True

    @classmethod
    def minimal(cls) -> BronzePersistencePolicy:
        """Keep lifecycle state and terminal summaries, omitting detailed evidence writes."""

        return cls(persist_diagnostic_evidence=False)


class BronzeControlPlaneManager(ControlPlaneManager):
    """Subclass to map the Bronze lifecycle to a company's ops and audit storage.

    This base has no connector or database-layout dependencies. Implement its abstract
    lifecycle methods; evidence-recording methods inherited from ``ControlPlaneManager`` are
    optional no-op hooks.
    """

    def __init__(
        self,
        *,
        persistence_policy: BronzePersistencePolicy | None = None,
        commit_metadata_enabled: bool = False,
    ) -> None:
        self._persistence_policy = persistence_policy or BronzePersistencePolicy()
        self._commit_metadata_enabled = commit_metadata_enabled

    @property
    def result_handler(self) -> ExecutionResultHandler:
        """Use manager result hooks by default; override to select an independent handler."""

        return self

    @property
    def persistence_policy(self) -> BronzePersistencePolicy:
        return getattr(self, "_persistence_policy", BronzePersistencePolicy())

    @abstractmethod
    def load_configurations(
        self,
        execution_group_id: str | None = None,
        *,
        source_to_bronze_config_ids: Sequence[str] | None = None,
    ) -> Mapping[str, ProducerExecutionSpec]:
        """Read enabled table parameters and return normalized execution specifications."""

        raise NotImplementedError

    @abstractmethod
    def prepare_execution(
        self,
        configurations: Mapping[str, ProducerExecutionSpec | Mapping[str, object]],
        *,
        execution_group_id: str | None = None,
        config_source: Literal["control_table", "inline"] = "inline",
        verbose: bool = True,
        save_snapshot: bool = True,
        source_reader_names: frozenset[str] | None = None,
    ) -> PreparedExecutionGroup:
        """Validate explicit table parameters and allocate a fresh Run without loading parameters."""

        raise NotImplementedError

    @abstractmethod
    def claim_bronze_run(
        self,
        execution: PreparedBronzeExecution,
        worker_id: str,
    ) -> tuple[Lease, ...]:
        """Claim one table execution and its leases atomically."""

        raise NotImplementedError

    @abstractmethod
    def load_source_cursor(
        self,
        execution: PreparedBronzeExecution,
        leases: Sequence[Lease],
    ) -> SourceCursor:
        """Read current progress after a claim, with lease checks when the project uses leases."""

        raise NotImplementedError

    @abstractmethod
    def resolve_source_boundary(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
    ) -> SourceBoundary:
        """Persist the first boundary and return it on a retry of this table execution."""

        raise NotImplementedError

    @abstractmethod
    def validate_leases(self, leases: Sequence[Lease]) -> None:
        """Reject expired leases or stale owners and fencing tokens."""

        raise NotImplementedError

    @abstractmethod
    def renew_leases(self, leases: Sequence[Lease]) -> None:
        """Extend leases only when ownership and fencing tokens still match."""

        raise NotImplementedError

    @abstractmethod
    def record_bronze_manifest_result(
        self, execution: PreparedBronzeExecution, result: BronzeManifestResult
    ) -> None:
        """Persist publication evidence idempotently for this composite execution key."""

        raise NotImplementedError

    @abstractmethod
    def advance_source_cursor(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
        manifest: BronzeManifestResult,
        reconciliation_result: ReconciliationResult,
        leases: Sequence[Lease],
    ) -> None:
        """Advance by compare-and-swap only with current fencing and successful evidence."""

        raise NotImplementedError

    def build_commit_metadata(
        self,
        execution: PreparedBronzeExecution,
    ) -> str | None:
        """Optionally create opaque metadata for this physical append invocation."""

        if not getattr(self, "_commit_metadata_enabled", False):
            return None
        return canonical_json(
            {
                "schema_version": 1,
                "operation_marker": f"append-{uuid4().hex}",
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
            }
        )

    @abstractmethod
    def record_bronze_run_result(self, result: ProducerRunResult) -> None:
        """Persist terminal evidence idempotently for this run and worker attempt."""

        raise NotImplementedError

    def handle_run_result(
        self,
        result: ProducerRunResult,
        execution: PreparedBronzeExecution,
    ) -> None:
        """Route complete producer evidence through this manager's persistence policy."""

        if self.persistence_policy.persist_diagnostic_evidence and (
            result.schema_validation is not None
            and result.schema_validation.pipeline_run_id == result.pipeline_run_id
            and result.schema_validation.source_to_bronze_config_id
            == result.source_to_bronze_config_id
            and result.schema_validation.schema_ref
            == execution.execution_spec.schema_policy.schema_ref
        ):
            self.record_schema_result(result.schema_validation)
        if (
            self.persistence_policy.persist_diagnostic_evidence
            and result.quality is not None
            and result.quality.pipeline_run_id == result.pipeline_run_id
            and result.quality.source_to_bronze_config_id == result.source_to_bronze_config_id
        ):
            self.record_quality_result(result.quality)
        if (
            self.persistence_policy.persist_diagnostic_evidence
            and result.reconciliation is not None
            and result.reconciliation.pipeline_run_id == result.pipeline_run_id
            and result.reconciliation.source_to_bronze_config_id
            == result.source_to_bronze_config_id
        ):
            self.record_reconciliation_result(result.reconciliation)
        if (
            result.pipeline_run_id != execution.pipeline_run_id
            or result.source_to_bronze_config_id != execution.source_to_bronze_config_id
        ):
            raise ValueError("producer result identity does not match the prepared execution")
        run_result_values = result.model_dump(mode="python")
        if not self.persistence_policy.persist_diagnostic_evidence:
            for field in (
                "source_read",
                "schema_validation",
                "quality",
                "reconciliation",
            ):
                run_result_values[field] = None
            run_result_values["evidence_refs"] = ()
        self.record_bronze_run_result(ProducerRunResult.model_validate(run_result_values))

    @abstractmethod
    def release_leases(self, leases: Sequence[Lease]) -> None:
        """Release only matching ownership while preserving monotonically increasing fences."""

        raise NotImplementedError

    @abstractmethod
    def record_execution_group_result(self, result: ExecutionGroupResult) -> None:
        """Persist the aggregate outcome for this group and worker attempt."""

        raise NotImplementedError


__all__ = ["BronzeControlPlaneManager", "BronzePersistencePolicy"]
