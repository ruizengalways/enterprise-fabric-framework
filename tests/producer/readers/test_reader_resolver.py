from unittest.mock import Mock

import pytest

from enterprise_fabric_framework.producer.readers import ReaderResolutionError, SourceReader, SourceReaderResolver


def test_resolver_constructs_reader_once_from_the_deployment_factory():
    reader = SourceReader()
    factory = Mock(return_value=reader)
    resolver = SourceReaderResolver({"custom_orders": factory})
    factory.assert_not_called()

    assert resolver.resolve("custom_orders") is reader
    assert resolver.resolve("custom_orders") is reader
    factory.assert_called_once_with()


def test_resolver_reports_an_unregistered_reader_without_instantiating_other_readers():
    factory = Mock()
    resolver = SourceReaderResolver({"configured": factory})

    with pytest.raises(ReaderResolutionError) as error:
        resolver.resolve("missing")

    assert error.value.code == "UNKNOWN_SOURCE_READER"
    assert "missing" in str(error.value)
    factory.assert_not_called()
