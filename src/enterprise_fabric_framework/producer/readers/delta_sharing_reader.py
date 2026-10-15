"""Delta Sharing source-reader implementation."""

from __future__ import annotations

from typing import Any

from enterprise_fabric_framework.connector.delta_sharing_connector import DeltaSharingConnector

from enterprise_fabric_framework.producer_api import SourceBoundary

from .reader import (
    SnapshotReadBoundary,
    SourceCaptureMode,
    SourceReadRequest,
    SourceReadResult,
    SourceReader,
    WatermarkReadBoundary,
)


class DeltaSharingReader(SourceReader):
    """Read Delta Sharing tables using snapshot or watermark request semantics.

    Args:
        spark: Active Spark session.
        profile_path: Runtime-only Delta Sharing profile path.

    Example:
        >>> reader = DeltaSharingReader(spark, profile_path="/runtime/profile.share")
        >>> result = reader.read(source_read_request)
        >>> result.evidence.capture_mode
        <SourceCaptureMode.WATERMARK: 'WATERMARK'>
    """

    supports_watermark = True

    def __init__(self, spark: Any, *, profile_path: str) -> None:
        """Configure one reader using an explicit runtime-only profile path."""
        if not isinstance(profile_path, str) or not profile_path.strip():
            raise ValueError("Delta Sharing profile_path must not be empty")
        connector = DeltaSharingConnector(spark, profile_path)
        super().__init__(connector)
        self._delta_sharing_connector = connector

    def prepare_boundary(self, source_object: str, boundary: SourceBoundary) -> SourceBoundary:
        """Pin the provider version before the manager records the read boundary."""
        if boundary.source_version is not None:
            return boundary
        version = self._delta_sharing_connector.table_version(source_object)
        return SourceBoundary.model_validate(
            boundary.model_copy(
                update={
                    "source_version": version,
                    "source_boundary_ref": f"{boundary.source_boundary_ref}#version={version}",
                }
            ).model_dump()
        )

    def read(self, request: SourceReadRequest) -> SourceReadResult:
        """Read the snapshot or watermark interval selected by ``request``."""

        boundary = request.boundary
        source_version = (
            boundary.source_version
            if isinstance(boundary, (SnapshotReadBoundary, WatermarkReadBoundary))
            else None
        )
        if source_version is not None and not isinstance(source_version, int):
            raise TypeError("Delta Sharing source version must be an integer")
        dataframe = self._delta_sharing_connector.read(
            request.plan.source_object,
            version=source_version,
        )
        if request.plan.capture_mode is SourceCaptureMode.WATERMARK:
            if not isinstance(boundary, WatermarkReadBoundary):
                raise TypeError("a WATERMARK read requires a WatermarkReadBoundary")
            watermark_column = request.plan.watermark_column or ""
            dataframe = dataframe.where(
                (dataframe[watermark_column] >= boundary.lower_bound)
                & (dataframe[watermark_column] < boundary.upper_bound)
            )
        return self.result_for(request, dataframe)


__all__ = ["DeltaSharingReader"]
