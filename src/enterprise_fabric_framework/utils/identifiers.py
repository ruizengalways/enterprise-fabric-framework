"""Validation and quoting for logical Spark relation references."""

from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_spark_relation(relation_ref: str) -> str:
    """Validate a dot-separated relation reference and quote every identifier segment."""

    segments = relation_ref.split(".")
    if not 1 <= len(segments) <= 3 or any(not _IDENTIFIER.fullmatch(item) for item in segments):
        raise ValueError(f"invalid Spark relation reference: {relation_ref!r}")
    return ".".join(f"`{segment}`" for segment in segments)


__all__ = ["quote_spark_relation"]
