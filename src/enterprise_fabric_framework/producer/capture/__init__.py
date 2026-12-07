"""Capture policies composed with connection-specific source readers."""

from .base import CaptureMethod
from .context import CaptureRequest
from .capture_method_resolver import (
    CaptureMethodResolver,
    DefaultCaptureMethodResolver,
    SUPPORTED_CAPTURE_METHOD_REFS,
)
from .full import FullCapture
from .sql_server_cdc import SqlServerCdcCapture
from .watermark import WatermarkCapture

__all__ = [
    "CaptureMethod",
    "CaptureRequest",
    "CaptureMethodResolver",
    "DefaultCaptureMethodResolver",
    "SUPPORTED_CAPTURE_METHOD_REFS",
    "FullCapture",
    "SqlServerCdcCapture",
    "WatermarkCapture",
]
