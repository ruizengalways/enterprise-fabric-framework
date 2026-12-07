"""Source readers for configured and public HTTP APIs."""

from __future__ import annotations

from dataclasses import replace
from urllib.parse import urlsplit, urlunsplit

from .api_client import ApiClient
from .connection_health import ConnectionHealth
from .reader import SourceReader


class HttpApiReader(SourceReader):
    """Check a configured HTTP API endpoint."""

    def __init__(
        self,
        url: str,
        *,
        health_path: str | None = None,
        timeout_seconds: float = 15,
    ) -> None:
        address = urlsplit(url)
        if address.scheme not in {"http", "https"} or not address.hostname or address.username is not None:
            raise ValueError("An HTTP API reader requires an HTTP(S) URL without embedded credentials")
        path = urlunsplit(("", "", address.path or "/", address.query, ""))
        self._client = ApiClient(
            f"{address.scheme}://{address.netloc}",
            health_path=path if health_path is None else health_path,
            timeout_seconds=timeout_seconds,
        )

    def health(self) -> ConnectionHealth:
        return replace(self._client.health(), connector_type=type(self).__name__)


class CitiBikeApiReader(SourceReader):
    """Check the Citi Bike GBFS feed discovery endpoint."""

    def __init__(self) -> None:
        self._client = ApiClient(
            "https://gbfs.citibikenyc.com",
            health_path="/gbfs/gbfs.json",
            timeout_seconds=15,
        )

    def health(self) -> ConnectionHealth:
        return replace(self._client.health(), connector_type=type(self).__name__)


class GitHubIssuesApiReader(SourceReader):
    """Check the public GitHub REST API using its metadata endpoint."""

    def __init__(self) -> None:
        self._client = ApiClient(
            "https://api.github.com",
            health_path="/meta",
            timeout_seconds=15,
        )

    def health(self) -> ConnectionHealth:
        return replace(self._client.health(), connector_type=type(self).__name__)


class OpenSkyApiReader(SourceReader):
    """Check the public OpenSky state-vector API."""

    def __init__(self) -> None:
        self._client = ApiClient(
            "https://opensky-network.org",
            health_path="/api/states/all?lamin=37&lamax=38&lomin=-123&lomax=-122",
            timeout_seconds=15,
        )

    def health(self) -> ConnectionHealth:
        return replace(self._client.health(), connector_type=type(self).__name__)


__all__ = ["CitiBikeApiReader", "GitHubIssuesApiReader", "HttpApiReader", "OpenSkyApiReader"]
