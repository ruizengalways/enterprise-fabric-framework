"""JDBC source-reader implementation."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from enterprise_fabric_framework.connector import JdbcConnector
from enterprise_fabric_framework.producer_api import SourceBoundary

from .reader import (
    SnapshotReadBoundary,
    SourceReader,
    SourceReadRequest,
    SourceReadResult,
    WatermarkReadBoundary,
)


class JdbcReader(SourceReader):
    """Read JDBC snapshots or bounded watermark ranges through Spark."""

    supports_watermark = True

    def __init__(
        self,
        spark: Any,
        *,
        url: str,
        username: str,
        password: str,
        options: Mapping[str, str] | None = None,
    ) -> None:
        """Configure one reader and connection for reuse across this pipeline's tables."""
        if not isinstance(url, str) or not url.strip():
            raise ValueError("JDBC url must not be empty")
        if not isinstance(username, str) or not username.strip():
            raise ValueError("JDBC username must not be empty")
        if not isinstance(password, str) or not password:
            raise ValueError("JDBC password must not be empty")
        connection_options = {} if options is None else options
        if not isinstance(connection_options, Mapping) or not all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in connection_options.items()
        ):
            raise ValueError("JDBC options must contain only string values")
        super().__init__(JdbcConnector(spark, url, username, password, connection_options))

    def prepare_boundary(self, source_object: str, boundary: SourceBoundary) -> SourceBoundary:
        """JDBC cannot supply or honor a source-version identity."""
        if boundary.source_version is not None:
            raise ValueError("JDBC reader does not support source-version reads")
        return boundary

    def read(self, request: SourceReadRequest) -> SourceReadResult:
        """Execute the frozen read while rejecting unsupported source-version claims."""

        boundary = request.boundary
        if isinstance(boundary, (SnapshotReadBoundary, WatermarkReadBoundary)):
            if boundary.source_version is not None:
                raise ValueError("JDBC reader does not support source-version reads")
        return self.read_from_request(request)


__all__ = ["JdbcReader"]
