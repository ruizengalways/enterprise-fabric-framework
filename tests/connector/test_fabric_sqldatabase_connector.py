from __future__ import annotations

from enterprise_fabric_framework.producer.readers.connection_health import ConnectionHealthStatus
from enterprise_fabric_framework.producer.readers.fabric_sqldatabase import FabricSqlDatabase


class _Cursor:
    def __init__(self) -> None:
        self.executed: tuple[str, tuple[object, ...]] | None = None
        self.closed = False

    def execute(self, statement: str, values: tuple[object, ...]) -> None:
        self.executed = (statement, values)

    def fetchone(self) -> tuple[int]:
        return (1,)

    def close(self) -> None:
        self.closed = True


class _Connection:
    def __init__(self, cursor: _Cursor | None = None) -> None:
        self.cursor_value = cursor or _Cursor()
        self.closed = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def close(self) -> None:
        self.closed = True


def test_connector_returns_the_raw_factory_connection() -> None:
    connection = _Connection()
    database = FabricSqlDatabase.from_connection_factory(lambda: connection)

    assert database.connect() is connection


def test_health_checks_and_closes_the_raw_connection() -> None:
    connection = _Connection()
    database = FabricSqlDatabase.from_connection_factory(lambda: connection)

    health = database.health()

    assert health.status is ConnectionHealthStatus.HEALTHY
    assert connection.cursor_value.executed == ("SELECT 1 AS healthy", ())
    assert connection.cursor_value.closed
    assert connection.closed


def test_health_returns_bounded_failure_evidence() -> None:
    class FailingCursor(_Cursor):
        def execute(self, statement: str, values: tuple[object, ...]) -> None:
            raise RuntimeError("secret-bearing driver detail")

    connection = _Connection(FailingCursor())

    health = FabricSqlDatabase.from_connection_factory(lambda: connection).health()

    assert health.status is ConnectionHealthStatus.UNHEALTHY
    assert health.detail == "RuntimeError"
    assert connection.cursor_value.closed
    assert connection.closed
