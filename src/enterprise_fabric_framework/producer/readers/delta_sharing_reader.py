"""Delta Sharing source-reader implementation."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

from enterprise_fabric_framework.producer.contracts import SourceBoundary

from .api_client import ApiClient
from .connection_health import ConnectionHealth, ConnectionHealthStatus
from .reader import DataFrame, SourceReader, validate_watermark_parameters


class DeltaSharingReader(SourceReader):
    """Read Delta Sharing tables using snapshot or watermark request semantics.

    Args:
        spark: Active Spark session.
        profile_path: Runtime-only Delta Sharing profile path.

    Example:
        >>> reader = DeltaSharingReader(spark, profile_path="/runtime/profile.share")
        >>> result = reader.read("FULL", table_name="share.schema.bike_trips", version=17)
    """

    supported_capture_modes = {"full": "read_full", "watermark": "read_watermark"}

    def __init__(
        self, spark: Any, *, profile_path: str, health_check_resource: str | None = None,
    ) -> None:
        """Configure one reader using an explicit runtime-only profile path."""
        if not isinstance(profile_path, str) or not profile_path.strip():
            raise ValueError("Delta Sharing profile_path must not be empty")
        self._spark = spark
        self._profile_path = profile_path
        self._health_check_resource = _optional_resource(health_check_resource)

    def prepare_boundary(self, source_object: str, boundary: SourceBoundary) -> SourceBoundary:
        """Pin the provider version before the manager records the read boundary."""
        if boundary.source_version is not None:
            return boundary
        version = self._table_version(source_object)
        return SourceBoundary.model_validate(
            boundary.model_copy(
                update={
                    "source_version": version,
                    "source_boundary_ref": f"{boundary.source_boundary_ref}#version={version}",
                }
            ).model_dump()
        )

    def read_full(self, table_name: str, *, version: int) -> DataFrame:
        """Read a complete snapshot at the pinned version; subclasses can specialize this read."""
        self._validate_read_full(table_name, version=version)
        if version is None:
            raise ValueError("Delta Sharing ingestion requires a pinned integer source version")
        return self._read_table(table_name, version=version)

    def read_watermark(
        self, table_name: str, *, watermark_column: str,
        lower_bound: object, upper_bound: object, version: int,
    ) -> DataFrame:
        """Read a half-open interval in the pinned table version."""
        self._validate_read_watermark(
            table_name, watermark_column=watermark_column,
            lower_bound=lower_bound, upper_bound=upper_bound, version=version,
        )
        if version is None or lower_bound is None:
            raise ValueError("Delta Sharing WATERMARK requires pinned bounds and source version")
        dataframe = self._read_table(table_name, version=version)
        return dataframe.where(
            (dataframe[watermark_column] >= lower_bound) & (dataframe[watermark_column] < upper_bound)
        )

    def _validate_read_full(self, table_name: str, *, version: int | None) -> None:
        _validate_table_name(table_name)
        if version is not None and (type(version) is not int or version < 0):
            raise ValueError("Delta Sharing requires a nonnegative integer source version")

    def _validate_read_watermark(
        self, table_name: str, *, watermark_column: str,
        lower_bound: object, upper_bound: object, version: int | None,
    ) -> None:
        self._validate_read_full(table_name, version=version)
        validate_watermark_parameters(watermark_column, lower_bound, upper_bound)

    def _table_version(self, table_name: str) -> int:
        """Obtain actual provider metadata with the optional Delta Sharing Python client."""
        _validate_table_name(table_name)
        from delta_sharing import get_table_version

        version = get_table_version(f"{self._profile_path}#{table_name}")
        if type(version) is not int or version < 0:
            raise ValueError("provider returned an invalid Delta Sharing table version")
        return version

    def _read_table(self, table_name: str, *, version: int | None = None) -> DataFrame:
        """Read all rows from one Delta Sharing table.

        Args:
            table_name: Shared object name, such as ``crm.customer``.

        Returns:
            A Spark DataFrame containing the complete shared object.
        """

        if not table_name.strip():
            raise ValueError("table_name must not be empty")

        reader = self._spark.read.format("deltaSharing")
        if version is not None:
            if version < 0:
                raise ValueError("Delta Sharing source version must be non-negative")
            reader = reader.option("versionAsOf", version)
        return reader.load(f"{self._profile_path}#{table_name}")

    def health(self) -> ConnectionHealth:
        """Request provider metadata through the bearer-token profile."""

        path = "/shares?maxResults=1"
        try:
            from delta_sharing.protocol import DeltaSharingProfile

            profile = DeltaSharingProfile.read_from_file(self._profile_path)
            if not profile.bearer_token:
                raise ValueError("Connection health requires a bearer-token Delta Sharing profile")
            if self._health_check_resource is not None:
                share, schema, table = (
                    quote(part, safe="") for part in self._health_check_resource.split(".")
                )
                path = f"/shares/{share}/schemas/{schema}/tables/{table}/metadata"
            health = ApiClient(
                profile.endpoint, access_token=profile.bearer_token,
                health_path=path, timeout_seconds=8,
            ).health()
        except Exception as error:
            return ConnectionHealth(
                connector_type=type(self).__name__,
                status=ConnectionHealthStatus.UNHEALTHY,
                resource_ref=self._health_check_resource or "/shares",
                detail=type(error).__name__,
            )
        return ConnectionHealth(
            connector_type=type(self).__name__,
            status=health.status,
            resource_ref=self._health_check_resource or "/shares",
            detail=health.detail,
        )


def _validate_table_name(table_name: str) -> None:
    parts = table_name.split(".") if isinstance(table_name, str) else []
    if len(parts) != 3 or any(not part.strip() for part in parts) or "#" in table_name:
        raise ValueError("table_name must have the form share.schema.table for Delta Sharing")


def _optional_resource(resource_ref: str | None) -> str | None:
    if resource_ref is None:
        return None
    if not resource_ref.strip():
        raise ValueError("health_check_resource must not be empty when supplied")
    return resource_ref


__all__ = ["DeltaSharingReader"]
