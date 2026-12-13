"""Bronze-writer contract for append-only Spark/Delta publication."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.utils import quote_spark_relation

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


class BronzeWriter(ABC):
    """Registered implementation that appends data to one Bronze target."""

    def validate_target(self, target_table: str) -> None:
        """Validate configured target parameters without writing data."""

    @abstractmethod
    def write(
        self, df: DataFrame, *, target_table: str, user_metadata: str | None = None,
    ) -> None:
        """Append data to the requested target; returning means the append completed."""

        raise NotImplementedError


class DeltaAppendBronzeWriter(BronzeWriter, ABC):
    """Shared physical Delta append behavior for EVENT_LOG and SNAPSHOT writers."""

    def validate_target(self, target_table: str) -> None:
        quote_spark_relation(target_table)

    def write(
        self, df: DataFrame, *, target_table: str, user_metadata: str | None = None,
    ) -> None:
        writer = df.write.format("delta").mode("append")
        if user_metadata is not None:
            writer = writer.option("userMetadata", user_metadata)
        writer.saveAsTable(quote_spark_relation(target_table))


__all__ = ["BronzeWriter", "DeltaAppendBronzeWriter"]
