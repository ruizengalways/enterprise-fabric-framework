"""Resolve configured source readers by deployment name and requested read mode."""

from collections.abc import Mapping
from typing import Any

from .jdbc_reader import JdbcReader
from .reader import SourceReader

_READER_TYPES: dict[str, type[SourceReader]] = {
    "local_postgres_jdbc": JdbcReader,
}


class ReaderResolutionError(ValueError):
    """A configured reader name or requested read mode cannot be resolved."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(detail)
        self.code = code


class SourceReaderResolver:
    """Create one reader lazily per configured name using the explicit class mapping."""

    def __init__(self, reader_options: Mapping[str, Mapping[str, Any]]) -> None:
        self._reader_options = {name: dict(options) for name, options in reader_options.items()}
        self._readers: dict[str, SourceReader] = {}

    @property
    def reader_names(self) -> frozenset[str]:
        return frozenset(_READER_TYPES.keys() & self._reader_options.keys())

    def resolve(self, read_mode: str, source_reader: str) -> SourceReader:
        reader_type = _READER_TYPES.get(source_reader)
        if reader_type is None:
            raise ReaderResolutionError(
                "UNKNOWN_SOURCE_READER", f"reader {source_reader!r} is not in the reader mapping"
            )
        if read_mode.lower() not in reader_type.supported_capture_modes:
            raise ReaderResolutionError(
                "READER_CAPTURE_MODE_UNSUPPORTED",
                f"reader {source_reader!r} ({reader_type.__name__}) does not support {read_mode}",
            )
        options = self._reader_options.get(source_reader)
        if options is None:
            raise ReaderResolutionError(
                "SOURCE_READER_NOT_CONFIGURED",
                f"reader {source_reader!r} has no connection settings",
            )
        if source_reader not in self._readers:
            self._readers[source_reader] = reader_type(**options)
        return self._readers[source_reader]
