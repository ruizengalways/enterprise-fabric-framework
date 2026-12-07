"""Bronze-writer contract for append-only Spark/Delta publication."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.utils import quote_spark_relation

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


@dataclass(slots=True)
class BronzeWriteRequest:
    dataframe: DataFrame
    target_table: str
    user_metadata: str | None = None


class BronzeWriter(ABC):
    """Registered implementation that appends data to one Bronze target."""

    def validate_target(self, target_table: str) -> None:
        """Validate configured target parameters without writing data."""

    @abstractmethod
    def write(self, request: BronzeWriteRequest) -> None:
        """Append data to the requested target; returning means the append completed."""

        raise NotImplementedError


class DeltaAppendBronzeWriter(BronzeWriter, ABC):
    """Shared physical Delta append behavior for EVENT_LOG and SNAPSHOT writers."""

    def validate_target(self, target_table: str) -> None:
        quote_spark_relation(target_table)

    def write(self, request: BronzeWriteRequest) -> None:
        writer = request.dataframe.write.format("delta").mode("append")
        if request.user_metadata is not None:
            writer = writer.option("userMetadata", request.user_metadata)
        writer.saveAsTable(quote_spark_relation(request.target_table))


def write_bronze(request: BronzeWriteRequest, writer: BronzeWriter) -> None:
    """Invoke a Bronze writer through the public writer contract."""

    writer.write(request)


__all__ = [
    "BronzeWriteRequest",
    "BronzeWriter",
    "DeltaAppendBronzeWriter",
    "write_bronze",
]
