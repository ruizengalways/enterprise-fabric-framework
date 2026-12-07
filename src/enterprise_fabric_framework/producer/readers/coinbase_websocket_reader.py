"""Reader for the Coinbase Exchange WebSocket endpoint."""

from __future__ import annotations

import asyncio
from urllib.parse import urlsplit

from .connection_health import ConnectionHealth, ConnectionHealthStatus
from .reader import SourceReader


class CoinbaseWebSocketReader(SourceReader):
    """Check the Coinbase Exchange WebSocket upgrade."""

    def __init__(
        self,
        *,
        url: str = "wss://ws-feed.exchange.coinbase.com",
        timeout_seconds: float = 15,
    ) -> None:
        address = urlsplit(url)
        if address.scheme not in {"ws", "wss"} or not address.hostname or address.username is not None:
            raise ValueError("The Coinbase reader requires a WebSocket URL without embedded credentials")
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
        from aiohttp import ClientSession, WSServerHandshakeError

        try:
            async with (
                asyncio.timeout(self._timeout_seconds),
                ClientSession(
                    headers={"User-Agent": "enterprise-fabric-framework-source-smoke/1.0"},
                ) as session,
                session.ws_connect(self._url),
            ):
                return None
        except WSServerHandshakeError as error:
            return f"HTTP {error.status}"


__all__ = ["CoinbaseWebSocketReader"]
