"""Capture policies composed with connection-specific source readers."""

from .base import CaptureMethod
from .capture_method_resolver import (
    CaptureMethodResolver,
    DefaultCaptureMethodResolver,
    SUPPORTED_CAPTURE_METHOD_REFS,
)
from .full import FullCapture
from .watermark import WatermarkCapture

__all__ = [
    "CaptureMethod",
    "CaptureMethodResolver",
    "DefaultCaptureMethodResolver",
    "SUPPORTED_CAPTURE_METHOD_REFS",
    "FullCapture",
    "WatermarkCapture",
]
