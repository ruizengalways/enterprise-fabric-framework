"""Resolve named reader factories supplied by the deployment."""

from collections.abc import Callable, Mapping

from .reader import SourceReader


class ReaderResolutionError(ValueError):
    """A configured reader name cannot be resolved."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(detail)
        self.code = code


class SourceReaderResolver:
    """Create and reuse one reader per configured deployment name."""

    def __init__(self, factories: Mapping[str, Callable[[], SourceReader]]) -> None:
        self._factories = dict(factories)
        self._readers: dict[str, SourceReader] = {}

    def resolve(self, name: str) -> SourceReader:
        factory = self._factories.get(name)
        if factory is None:
            raise ReaderResolutionError("UNKNOWN_SOURCE_READER", f"no reader configured for {name!r}")
        if name not in self._readers:
            self._readers[name] = factory()
        return self._readers[name]
