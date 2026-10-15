"""Consumer projections derived from authoritative Silver history."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.consumer.delivery import FrozenSilverPlan

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


@dataclass(slots=True)
class ProjectionResult:
    dataframe: DataFrame
    evidence_ref: str | None = None


def project_current_state(dataframe: DataFrame, plan: FrozenSilverPlan) -> ProjectionResult:
    """Build a current-state projection from authoritative Spark/Delta history."""

    raise NotImplementedError


__all__ = ["ProjectionResult", "project_current_state"]
