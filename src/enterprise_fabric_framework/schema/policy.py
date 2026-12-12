"""Frozen schema columns and compatibility policies."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import Field

from enterprise_fabric_framework.contracts import JsonContract


class SchemaMode(StrEnum):
    STRICT = "STRICT"
    ADDITIVE_NULLABLE = "ADDITIVE_NULLABLE"


class FrozenSchemaColumn(JsonContract):
    schema_version: Literal[1] = 1
    name: str = Field(min_length=1)
    data_type: str = Field(min_length=1)
    nullable: bool


class FrozenSchemaPolicy(JsonContract):
    schema_version: Literal[1] = 1
    schema_ref: str = Field(min_length=1)
    mode: SchemaMode
    columns: tuple[FrozenSchemaColumn, ...]

    def validate_watermark_column(self, column_name: str | None) -> None:
        if self.mode is SchemaMode.STRICT and column_name is not None:
            if not any(column.name.casefold() == column_name.casefold() for column in self.columns):
                raise ValueError(f"watermark_column {column_name!r} is missing from the declared source schema")


__all__ = [
    "SchemaMode",
    "FrozenSchemaColumn",
    "FrozenSchemaPolicy",
]
