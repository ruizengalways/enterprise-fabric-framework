import pytest

from enterprise_fabric_framework.producer.capture import (
    DefaultCaptureMethodResolver,
    FullCapture,
    WatermarkCapture,
)


@pytest.mark.parametrize(
    ("reference", "implementation"),
    [
        ("full@1", FullCapture),
        ("watermark@1", WatermarkCapture),
    ],
)
def test_default_resolver_selects_advertised_capture(reference, implementation):
    resolver = DefaultCaptureMethodResolver()
    assert reference in resolver.supported_refs
    assert isinstance(resolver.resolve(reference), implementation)


def test_unknown_reference_is_rejected_without_falling_back_to_a_default():
    with pytest.raises(LookupError, match="unsupported capture-method reference"):
        DefaultCaptureMethodResolver().resolve("watermark_missing@1")
