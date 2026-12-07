"""Reader for the Wikimedia recent-change SSE endpoint."""

from __future__ import annotations

import asyncio
from urllib.parse import urlsplit

from .connection_health import ConnectionHealth, ConnectionHealthStatus
from .reader import SourceReader


class WikimediaSseReader(SourceReader):
    """Check the Wikimedia SSE endpoint using its event-stream handshake."""

    def __init__(
        self,
        *,
        url: str = "https://stream.wikimedia.org/v2/stream/recentchange",
        timeout_seconds: float = 15,
    ) -> None:
        address = urlsplit(url)
        if address.scheme not in {"http", "https"} or not address.hostname or address.username is not None:
            raise ValueError("The Wikimedia SSE reader requires an HTTP(S) URL without embedded credentials")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._url = url
        self._resource = address.path or "/"
        self._timeout_seconds = timeout_seconds

    def health(self) -> ConnectionHealth:
        handshake = self._handshake()
        try:
            detail = asyncio.run(handshake)
        except Exception as error:
            detail = type(error).__name__
        finally:
            handshake.close()
        status = (
            ConnectionHealthStatus.HEALTHY if detail is None else ConnectionHealthStatus.UNHEALTHY
        )
        return ConnectionHealth(
            type(self).__name__, status, resource_ref=self._resource, detail=detail,
        )

    async def _handshake(self) -> str | None:
        from aiohttp import ClientSession, ClientTimeout

        async with ClientSession(
            timeout=ClientTimeout(total=self._timeout_seconds),
            headers={
                "User-Agent": "enterprise-fabric-framework-source-smoke/1.0",
                "Accept": "text/event-stream",
            },
        ) as session, session.get(self._url) as response:
            if not 200 <= response.status < 300:
                return f"HTTP {response.status}"
            if response.content_type != "text/event-stream":
                return "Unexpected content type"
            return None


__all__ = ["WikimediaSseReader"]
