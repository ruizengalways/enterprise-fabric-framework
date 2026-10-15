"""Optional exact Delta commit association, separate from physical publication."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.utils import quote_spark_relation

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


@dataclass(frozen=True, slots=True)
class DeltaCommitEvidence:
    delta_version: int


class DeltaCommitEvidenceResolver(ABC):
    """Optionally associate one tagged append invocation with exact Delta history."""

    @abstractmethod
    def resolve(
        self,
        dataframe: DataFrame,
        target_table: str,
        user_metadata: str,
    ) -> DeltaCommitEvidence:
        raise NotImplementedError


class SparkDeltaCommitEvidenceResolver(DeltaCommitEvidenceResolver):
    """Match exactly one history entry by its opaque userMetadata value."""

    def resolve(
        self,
        dataframe: DataFrame,
        target_table: str,
        user_metadata: str,
    ) -> DeltaCommitEvidence:
        spark = getattr(dataframe, "sparkSession", None)
        if spark is None:
            raise RuntimeError("DataFrame does not expose its SparkSession for commit evidence")
        from pyspark.sql import functions

        rows = (
            spark.sql(f"DESCRIBE HISTORY {quote_spark_relation(target_table)}")
            .where(functions.col("userMetadata") == user_metadata)
            .limit(2)
            .collect()
        )
        if len(rows) != 1:
            raise LookupError(
                "exactly one Delta history entry must match the supplied userMetadata"
            )
        values = rows[0].asDict(recursive=True)
        return DeltaCommitEvidence(delta_version=int(values["version"]))


__all__ = [
    "DeltaCommitEvidence",
    "DeltaCommitEvidenceResolver",
    "SparkDeltaCommitEvidenceResolver",
]
