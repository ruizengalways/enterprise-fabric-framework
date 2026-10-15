"""Reusable DB-API execution and transaction support."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

Result = TypeVar("Result")
SqlParameters = Mapping[str, object]
SqlRow = Mapping[str, object]


@dataclass(frozen=True, slots=True)
class SqlCommand:
    """One parameterized SQL command in an atomic write list."""

    statement: str
    parameters: SqlParameters


# Preserve SQL literals, quoted identifiers, and comments when binding named values.
_SQL_TOKEN = re.compile(
    r"'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|\[(?:\]\]|[^\]])*\]"
    r"|--[^\r\n]*|/\*[\s\S]*?\*/"
    r"|(?<!:):(?P<parameter>[A-Za-z_][A-Za-z0-9_]*)"
)


class SqlExecutor:
    """Execute bound DB-API operations with fresh connections and transactional writes."""

    def __init__(self, connection_factory: Callable[[], Any]) -> None:
        self._connect = connection_factory

    def _bind_parameters(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> tuple[str, tuple[object, ...]]:
        """Bind named values for a qmark driver; override for another DB-API paramstyle."""

        return _bind_named_parameters(statement, parameters)

    def _fetch_one(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> SqlRow | None:
        """Run a parameterized query returning at most one row."""

        sql, values = self._bind_parameters(statement, parameters)
        connection = self._connect()
        cursor: Any | None = None
        try:
            cursor = connection.cursor()
            cursor.execute(sql, values)
            return _one_or_none(cursor)
        finally:
            _close_resources(cursor, connection)

    def _fetch_all(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> tuple[SqlRow, ...]:
        """Run a parameterized query returning bounded rows."""

        sql, values = self._bind_parameters(statement, parameters)
        connection = self._connect()
        cursor: Any | None = None
        try:
            cursor = connection.cursor()
            cursor.execute(sql, values)
            return _all(cursor)
        finally:
            _close_resources(cursor, connection)

    def _execute(self, statement: str, parameters: SqlParameters) -> int:
        """Run one transactional parameterized SQL command."""

        return self._transaction(
            statement,
            parameters,
            collect=lambda cursor: int(cursor.rowcount),
        )

    def _execute_fetch_all(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> tuple[SqlRow, ...]:
        """Run a transactional command returning bounded rows."""

        return self._transaction(statement, parameters, collect=_all)

    def _execute_fetch_one(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> SqlRow | None:
        """Run a transactional command returning at most one row."""

        return self._transaction(statement, parameters, collect=_one_or_none)

    def _execute_write_list(self, commands: Sequence[SqlCommand]) -> int:
        """Execute a sequence of parameterized writes atomically on one connection."""

        if not commands:
            return 0
        connection = self._connect()
        cursor: Any | None = None
        try:
            cursor = connection.cursor()
            affected_rows = 0
            for command in commands:
                sql, values = self._bind_parameters(command.statement, command.parameters)
                cursor.execute(sql, values)
                rowcount = getattr(cursor, "rowcount", -1)
                if isinstance(rowcount, int) and rowcount >= 0:
                    affected_rows += rowcount
            connection.commit()
            return affected_rows
        except BaseException:
            connection.rollback()
            raise
        finally:
            _close_resources(cursor, connection)

    def _transaction(
        self,
        statement: str,
        parameters: SqlParameters,
        *,
        collect: Callable[[Any], Result],
    ) -> Result:
        sql, values = self._bind_parameters(statement, parameters)
        connection = self._connect()
        cursor: Any | None = None
        try:
            cursor = connection.cursor()
            cursor.execute(sql, values)
            value = collect(cursor)
            connection.commit()
            return value
        except BaseException:
            connection.rollback()
            raise
        finally:
            _close_resources(cursor, connection)


def _all(cursor: Any) -> tuple[SqlRow, ...]:
    columns = _column_names(cursor)
    return tuple(dict(zip(columns, row, strict=True)) for row in cursor.fetchall())


def _one_or_none(cursor: Any) -> SqlRow | None:
    columns = _column_names(cursor)
    first = cursor.fetchone()
    if first is None:
        return None
    if cursor.fetchone() is not None:
        raise RuntimeError("expected at most one row")
    return dict(zip(columns, first, strict=True))


def _column_names(cursor: Any) -> tuple[str, ...]:
    description = cursor.description
    if description is None:
        return ()
    return tuple(str(column[0]) for column in description)


def _bind_named_parameters(
    statement: str,
    parameters: SqlParameters,
) -> tuple[str, tuple[object, ...]]:
    names: list[str] = []

    def replace(match: re.Match[str]) -> str:
        name = match.group("parameter")
        if name is None:
            return match.group(0)
        names.append(name)
        return "?"

    sql = _SQL_TOKEN.sub(replace, statement)
    missing = [name for name in names if name not in parameters]
    if missing:
        raise KeyError(f"missing SQL parameter: {missing[0]}")
    return sql, tuple(parameters[name] for name in names)


def _close(resource: Any | None) -> None:
    if resource is None:
        return
    close = getattr(resource, "close", None)
    if callable(close):
        close()


def _close_resources(cursor: Any | None, connection: Any) -> None:
    try:
        _close(cursor)
    finally:
        _close(connection)


__all__ = ["SqlCommand", "SqlExecutor"]
