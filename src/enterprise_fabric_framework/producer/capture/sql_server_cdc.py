"""Select the committed position for SQL Server CDC boundary discovery."""

from datetime import datetime
import re

from enterprise_fabric_framework.producer.contracts import (
    CaptureMode,
    SourceBoundary,
    SourceCursor,
)

from .base import CaptureMethod, boundary_reference
from .context import CaptureRequest


SQL_SERVER_CDC_CURSOR_REF = "cursor.sql_server_cdc@1"
UNINITIALIZED_LSN = "0x00000000000000000000"


def sql_server_lsn(value: object) -> str:
    """Normalize a SQL Server binary(10) LSN persisted as hexadecimal text."""
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-fA-F]{20}", value):
        raise ValueError("SQL Server CDC requires a binary(10) LSN in hexadecimal notation")
    return value.lower()


class SqlServerCdcCapture(CaptureMethod):
    """Resume at the committed LSN and let the reader freeze the available interval."""

    capture_mode: CaptureMode = "CDC"

    def build_boundary(
        self,
        request: CaptureRequest,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        if request.capture_mode != self.capture_mode:
            raise ValueError("SqlServerCdcCapture requires CDC capture_mode")
        checkpoint = UNINITIALIZED_LSN
        source_version: int | None = None
        if cursor.row_version:
            if cursor.cursor_schema_ref != SQL_SERVER_CDC_CURSOR_REF:
                raise ValueError("unexpected SQL Server CDC cursor schema")
            checkpoint = sql_server_lsn(cursor.cursor_payload.get("lsn"))
            cursor_version = cursor.cursor_payload.get("source_version")
            if (
                type(cursor_version) is not int
                or cursor_version < 0
                or checkpoint == UNINITIALIZED_LSN
            ):
                raise ValueError("invalid SQL Server CDC cursor")
            source_version = cursor_version
        if request.boundary is not None:
            lower = sql_server_lsn(request.boundary.lower_bound)
            upper = sql_server_lsn(request.boundary.upper_bound)
            if upper < checkpoint or (
                source_version is not None
                and (lower <= checkpoint or request.boundary.source_version != source_version)
            ):
                raise ValueError("pinned CDC boundary conflicts with the committed cursor")
            return request.boundary
        return SourceBoundary(
            source_boundary_ref=boundary_reference(request, checkpoint, checkpoint),
            source_version=source_version,
            lower_bound=checkpoint,
            upper_bound=checkpoint,
        )
