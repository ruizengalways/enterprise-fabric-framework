"""Storage-independent control-plane manager extension point."""

from __future__ import annotations

from abc import ABC

from enterprise_fabric_framework.quality import QualityRunResult
from enterprise_fabric_framework.reconciliation import ReconciliationResult
from enterprise_fabric_framework.schema import SchemaValidationResult

class ControlPlaneManager(ABC):
    """Own runtime control state and persistence of component evidence.

    Evaluators return typed results. The runtime passes those results here; storage-specific
    implementations decide how evidence is persisted. Evidence recording hooks are optional and
    default to no-ops.
    """

    def record_schema_result(self, result: SchemaValidationResult) -> None:
        """Optionally persist schema evidence, including failures, with idempotent replay."""

        pass

    def record_quality_result(self, result: QualityRunResult) -> None:
        """Optionally persist quality evidence, including failures, with idempotent replay."""

        pass

    def record_reconciliation_result(self, result: ReconciliationResult) -> None:
        """Optionally persist reconciliation evidence, including failures, with idempotent replay."""

        pass


__all__ = ["ControlPlaneManager"]
