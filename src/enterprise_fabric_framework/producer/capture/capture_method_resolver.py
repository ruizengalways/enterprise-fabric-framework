"""Resolve capture methods by registered descriptive names."""

from abc import ABC, abstractmethod

from enterprise_fabric_framework.producer.contracts import (
    DEFAULT_CAPTURE_METHOD_REFS,
    LEGACY_CAPTURE_METHOD_REFS,
    BuiltinCaptureMethodRef,
    CaptureMode,
    canonical_capture_method_ref,
)

from .base import CaptureMethod
from .full import FullCapture
from .sql_server_cdc import SqlServerCdcCapture
from .watermark import WatermarkCapture

SUPPORTED_CAPTURE_METHOD_REFS = frozenset((*BuiltinCaptureMethodRef, *LEGACY_CAPTURE_METHOD_REFS))


class CaptureMethodResolver(ABC):
    """Select a capture implementation without reading control tables or connectors."""

    def resolve_for_mode(self, capture_mode: CaptureMode) -> CaptureMethod:
        """Compose the default policy for a configured capture mode."""
        return self.resolve(DEFAULT_CAPTURE_METHOD_REFS[capture_mode])

    @property
    @abstractmethod
    def supported_refs(self) -> frozenset[str]:
        """Stable method references provided by this released resolver."""
        raise NotImplementedError

    @abstractmethod
    def resolve(self, capture_method_ref: str) -> CaptureMethod:
        """Create the algorithm selected for one table execution."""
        raise NotImplementedError


class DefaultCaptureMethodResolver(CaptureMethodResolver):
    """Resolve built-in full, timestamp watermark, and SQL Server CDC capture."""

    @property
    def supported_refs(self) -> frozenset[str]:
        return SUPPORTED_CAPTURE_METHOD_REFS

    def resolve(self, capture_method_ref: str) -> CaptureMethod:
        name = canonical_capture_method_ref(capture_method_ref)
        if name == BuiltinCaptureMethodRef.FULL_SNAPSHOT:
            return FullCapture()
        if name == BuiltinCaptureMethodRef.TIMESTAMP_WATERMARK:
            return WatermarkCapture()
        if name == BuiltinCaptureMethodRef.SQL_SERVER_CDC_LSN:
            return SqlServerCdcCapture()
        raise LookupError(f"unsupported capture-method reference: {capture_method_ref}")
