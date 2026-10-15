from __future__ import annotations

from collections.abc import Mapping

import pytest

from enterprise_fabric_framework.control_plane import ControlPlaneManager
from enterprise_fabric_framework.control_plane.sql import SqlCommand, SqlExecutor


class _Cursor:
    description = (("value",),)
    rowcount = 1

    def __init__(
        self,
        rows: tuple[tuple[object, ...], ...] = ((1,),),
        *,
        execute_error: Exception | None = None,
        execute_error_statement: str | None = None,
    ) -> None:
        self.rows = list(rows)
        self.execute_error = execute_error
        self.execute_error_statement = execute_error_statement
        self.executed: tuple[str, tuple[object, ...]] | None = None
        self.executions: list[tuple[str, tuple[object, ...]]] = []
        self.closed = False

    def execute(self, statement: str, values: tuple[object, ...]) -> None:
        self.executed = (statement, values)
        self.executions.append(self.executed)
        if self.execute_error is not None or statement == self.execute_error_statement:
            if self.execute_error is not None:
                raise self.execute_error
            raise RuntimeError("statement failed")

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def close(self) -> None:
        self.closed = True


class _Connection:
    def __init__(self, cursor: _Cursor) -> None:
        self.cursor_value = cursor
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _Executor(SqlExecutor):
    def fetch_one(self, statement: str, parameters: Mapping[str, object]):
        return self._fetch_one(statement, parameters)

    def execute(self, statement: str, parameters: Mapping[str, object]) -> int:
        return self._execute(statement, parameters)


def _manager(connection: _Connection) -> _Executor:
    return _Executor(lambda: connection)


def test_control_plane_evidence_recorders_are_optional() -> None:
    manager = ControlPlaneManager()

    manager.record_schema_result(None)
    manager.record_quality_result(None)
    manager.record_reconciliation_result(None)


def test_control_plane_binds_repeated_named_parameters_and_maps_rows() -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)

    row = _manager(connection).fetch_one(
        "SELECT :second AS value WHERE :first = :second",
        {"first": 1, "second": 2},
    )

    assert row == {"value": 1}
    assert cursor.executed == ("SELECT ? AS value WHERE ? = ?", (2, 1, 2))
    assert connection.commits == 0
    assert cursor.closed
    assert connection.closed


def test_control_plane_commits_transactional_commands() -> None:
    cursor = _Cursor(rows=())
    connection = _Connection(cursor)

    rowcount = _manager(connection).execute("UPDATE ops.test SET value = :value", {"value": 7})

    assert rowcount == 1
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.closed


def test_control_plane_rolls_back_failed_transactional_commands() -> None:
    cursor = _Cursor(execute_error=RuntimeError("boom"))
    connection = _Connection(cursor)

    with pytest.raises(RuntimeError, match="boom"):
        _manager(connection).execute("UPDATE ops.test SET value = :value", {"value": 7})

    assert connection.commits == 0
    assert connection.rollbacks == 1
    assert cursor.closed
    assert connection.closed


def test_control_plane_rejects_missing_parameters_before_connecting() -> None:
    connected = False

    def connect() -> _Connection:
        nonlocal connected
        connected = True
        return _Connection(_Cursor())

    manager = _Executor(connect)

    with pytest.raises(KeyError, match="missing"):
        manager.fetch_one("SELECT :missing", {})

    assert not connected


def test_control_plane_rejects_more_than_one_row() -> None:
    connection = _Connection(_Cursor(rows=((1,), (2,))))

    with pytest.raises(RuntimeError, match="at most one"):
        _manager(connection).fetch_one("SELECT :value AS value", {"value": 1})

    assert connection.closed


def test_custom_sql_preserves_colons_in_literals_identifiers_and_comments() -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    statement = (
        "SELECT 'company:ops', 'it''s:audit', [column:name], \"column:name\", :value "
        "/* :not_a_parameter */ -- :also_not_a_parameter\n"
        "WHERE :value = 7"
    )

    _manager(connection).fetch_one(statement, {"value": 7})

    assert cursor.executed == (statement.replace(":value", "?"), (7, 7))


def test_subclass_can_adapt_parameter_binding_for_another_driver() -> None:
    class FormatExecutor(_Executor):
        def _bind_parameters(self, statement, parameters):
            sql, values = super()._bind_parameters(statement, parameters)
            return sql.replace("?", "%s"), values

    cursor = _Cursor()
    connection = _Connection(cursor)

    FormatExecutor(lambda: connection).execute(
        "UPDATE ops.run SET status = :status", {"status": "OK"}
    )

    assert cursor.executed == ("UPDATE ops.run SET status = %s", ("OK",))
    assert connection.commits == 1


def test_sql_like_values_remain_bound_data() -> None:
    cursor = _Cursor(rows=())
    connection = _Connection(cursor)
    payload = "x'); DROP TABLE ops.run; --"

    _manager(connection).execute(
        "INSERT INTO ops.audit (payload) VALUES (:payload)",
        {"payload": payload},
    )

    assert cursor.executed == (
        "INSERT INTO ops.audit (payload) VALUES (?)",
        (payload,),
    )


def test_sql_executor_write_list_commits_all_commands_together() -> None:
    cursor = _Cursor(rows=())
    connection = _Connection(cursor)
    executor = _manager(connection)

    affected = executor._execute_write_list(
        (
            SqlCommand("INSERT INTO ops.first (value) VALUES (:value)", {"value": 1}),
            SqlCommand("INSERT INTO ops.second (value) VALUES (:value)", {"value": 2}),
        )
    )

    assert affected == 2
    assert cursor.executions == [
        ("INSERT INTO ops.first (value) VALUES (?)", (1,)),
        ("INSERT INTO ops.second (value) VALUES (?)", (2,)),
    ]
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert cursor.closed
    assert connection.closed


def test_sql_executor_write_list_rolls_back_and_closes_after_partial_failure() -> None:
    cursor = _Cursor(execute_error_statement="INSERT INTO ops.second (value) VALUES (?)")
    connection = _Connection(cursor)
    executor = _manager(connection)

    with pytest.raises(RuntimeError, match="statement failed"):
        executor._execute_write_list(
            (
                SqlCommand("INSERT INTO ops.first (value) VALUES (:value)", {"value": 1}),
                SqlCommand("INSERT INTO ops.second (value) VALUES (:value)", {"value": 2}),
            )
        )

    assert connection.commits == 0
    assert connection.rollbacks == 1
    assert len(cursor.executions) == 2
    assert cursor.closed
    assert connection.closed


def test_connection_closes_if_cursor_close_raises() -> None:
    class FailingCloseCursor(_Cursor):
        def close(self) -> None:
            super().close()
            raise RuntimeError("cursor close failed")

    cursor = FailingCloseCursor()
    connection = _Connection(cursor)

    with pytest.raises(RuntimeError, match="cursor close failed"):
        _manager(connection).fetch_one("SELECT 1 AS value", {})

    assert cursor.closed
    assert connection.closed
