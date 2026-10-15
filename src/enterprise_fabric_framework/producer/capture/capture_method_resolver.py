"""Resolve versioned capture-method references within the capture package."""

from abc import ABC, abstractmethod

from .base import CaptureMethod
from .full import FullCapture
from .watermark import WatermarkCapture

SUPPORTED_CAPTURE_METHOD_REFS = frozenset({"full@1", "watermark@1"})


class CaptureMethodResolver(ABC):
    """Select a capture implementation without reading control tables or connectors."""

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
    """Resolve built-in full and timestamp-watermark capture algorithms."""

    @property
    def supported_refs(self) -> frozenset[str]:
        return SUPPORTED_CAPTURE_METHOD_REFS

    def resolve(self, capture_method_ref: str) -> CaptureMethod:
        if capture_method_ref == "full@1":
            return FullCapture()
        if capture_method_ref == "watermark@1":
            return WatermarkCapture()
        raise LookupError(f"unsupported capture-method reference: {capture_method_ref}")
