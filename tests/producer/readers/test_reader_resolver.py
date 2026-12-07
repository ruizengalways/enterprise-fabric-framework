import pytest

from enterprise_fabric_framework.producer.readers import (
    JdbcReader,
    ReaderResolutionError,
    SourceReaderResolver,
)


def test_reader_resolver_selects_the_mapped_class_and_reuses_it_across_modes():
    resolver = SourceReaderResolver(
        {
            "local_postgres_jdbc": {
                "spark": object(),
                "url": "jdbc:postgresql://localhost/orders",
                "username": "test",
                "password": "fixture",
            },
        }
    )

    reader = resolver.resolve("FULL", "local_postgres_jdbc")

    assert isinstance(reader, JdbcReader)
    assert resolver.reader_names == {"local_postgres_jdbc"}
    assert resolver.resolve("WATERMARK", "local_postgres_jdbc") is reader


@pytest.mark.parametrize(
    ("read_mode", "name", "error_code"),
    [
        ("FULL", "unknown", "UNKNOWN_SOURCE_READER"),
        ("CDC", "local_postgres_jdbc", "READER_CAPTURE_MODE_UNSUPPORTED"),
    ],
)
def test_reader_resolver_rejects_invalid_selection_before_creating_a_reader(
    read_mode, name, error_code
):
    resolver = SourceReaderResolver({"local_postgres_jdbc": {"password": ""}, "unknown": {}})

    assert resolver.reader_names == {"local_postgres_jdbc"}

    with pytest.raises(ReaderResolutionError) as raised:
        resolver.resolve(read_mode, name)

    assert raised.value.code == error_code
    assert name in str(raised.value)


def test_mapped_reader_requires_deployment_connection_settings():
    resolver = SourceReaderResolver({})

    with pytest.raises(ReaderResolutionError) as raised:
        resolver.resolve("FULL", "local_postgres_jdbc")

    assert raised.value.code == "SOURCE_READER_NOT_CONFIGURED"
