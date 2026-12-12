"""DB-API execution and transaction support for the control plane."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import logging
import re
from typing import Any, Literal, TypeVar

Result = TypeVar("Result")
SqlParameters = Mapping[str, object]
SqlRow = dict[str, object]
FetchRows = Callable[[str, SqlParameters], tuple[SqlRow, ...]]
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SqlCommand:
    """One parameterized SQL command in an atomic write list."""

    statement: str
    parameters: SqlParameters


_SQL_TOKEN = re.compile(
    r"'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|\[(?:\]\]|[^\]])*\]"
    r"|--[^\r\n]*|/\*|(?<!:):(?P<parameter>[A-Za-z_][A-Za-z0-9_]*)"
)
_COMMENT_DELIMITER = re.compile(r"/\*|\*/")


class SqlExecutor:
    """Run each operation on a fresh DB-API connection with explicit write transactions."""

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        paramstyle: Literal["qmark", "format"] = "qmark",
    ) -> None:
        self._connect = connection_factory
        try:
            self._placeholder = {"qmark": "?", "format": "%s"}[paramstyle]
        except KeyError:
            raise ValueError("SQL paramstyle must be qmark or format") from None

    def fetch_one(self, statement: str, parameters: SqlParameters) -> SqlRow | None:
        return self._run_one(statement, parameters, collect=_one_or_none, write=False)

    def fetch_all(self, statement: str, parameters: SqlParameters) -> tuple[SqlRow, ...]:
        return self._run_one(statement, parameters, collect=_all, write=False)

    def read_consistently(self, operation: Callable[[FetchRows], Result]) -> Result:
        """Read related SQL Server metadata on one connection at serializable isolation."""
        def read(cursor: Any) -> Result:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")

            def fetch(statement: str, parameters: SqlParameters) -> tuple[SqlRow, ...]:
                sql, values = _bind_named_parameters(statement, parameters, self._placeholder)
                return _execute_and_collect(cursor, sql, values, _all)

            return operation(fetch)

        return self._with_cursor(read, write=True)

    def execute(self, statement: str, parameters: SqlParameters) -> int:
        return self.execute_batch((SqlCommand(statement, parameters),))

    def execute_fetch_one(
        self,
        statement: str,
        parameters: SqlParameters,
    ) -> SqlRow | None:
        return self._run_one(statement, parameters, collect=_one_or_none, write=True)

    def execute_fetch_all(
        self,
        statement: str,
        parameters: SqlParameters,
        *,
        validate: Callable[[tuple[SqlRow, ...]], None] | None = None,
    ) -> tuple[SqlRow, ...]:
        def collect(cursor: Any) -> tuple[SqlRow, ...]:
            rows = _all(cursor)
            if validate is not None:
                validate(rows)
            return rows

        return self._run_one(statement, parameters, collect=collect, write=True)

    def execute_batch(self, commands: Sequence[SqlCommand]) -> int:
        """Execute ordered writes atomically and sum known affected-row counts."""
        if not commands:
            return 0
        bound = [
            _bind_named_parameters(command.statement, command.parameters, self._placeholder)
            for command in commands
        ]

        def apply(cursor: Any) -> int:
            affected = 0
            for sql, values in bound:
                cursor.execute(sql, values)
                rowcount = getattr(cursor, "rowcount", -1)
                if type(rowcount) is int and rowcount >= 0:
                    affected += rowcount
                _drain_results(cursor)
            return affected

        return self._with_cursor(apply, write=True)

    def _run_one(
        self,
        statement: str,
        parameters: SqlParameters,
        *,
        collect: Callable[[Any], Result],
        write: bool,
    ) -> Result:
        sql, values = _bind_named_parameters(statement, parameters, self._placeholder)

        def apply(cursor: Any) -> Result:
            return _execute_and_collect(cursor, sql, values, collect)

        return self._with_cursor(apply, write=write)

    def _with_cursor(self, operation: Callable[[Any], Result], *, write: bool) -> Result:
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            result = operation(cursor)
            if write:
                connection.commit()
        except BaseException:
            try:
                connection.rollback()
            except Exception:
                LOGGER.warning("SQL rollback failed")
            _close_resources(cursor, connection, suppress=True)
            raise
        _close_resources(cursor, connection, suppress=False)
        return result


def _execute_and_collect(
    cursor: Any, sql: str, values: tuple[object, ...], collect: Callable[[Any], Result],
) -> Result:
    cursor.execute(sql, values)
    # A T-SQL batch can return row counts before its result projection.
    advance = getattr(cursor, "nextset", None)
    while cursor.description is None and callable(advance):
        if not advance():
            return collect(cursor)
    value = collect(cursor)
    _drain_results(cursor)
    return value


def _all(cursor: Any) -> tuple[SqlRow, ...]:
    columns = _column_names(cursor)
    if not columns:
        return ()
    return tuple(dict(zip(columns, row, strict=True)) for row in cursor.fetchall())


def _one_or_none(cursor: Any) -> SqlRow | None:
    columns = _column_names(cursor)
    if not columns:
        return None
    first = cursor.fetchone()
    if first is None:
        return None
    if cursor.fetchone() is not None:
        raise RuntimeError("expected at most one SQL row")
    return dict(zip(columns, first, strict=True))


def _column_names(cursor: Any) -> tuple[str, ...]:
    return tuple(str(column[0]) for column in (cursor.description or ()))


def _drain_results(cursor: Any) -> None:
    advance = getattr(cursor, "nextset", None)
    while callable(advance) and advance():
        pass


def _bind_named_parameters(
    statement: str,
    parameters: SqlParameters,
    placeholder: str = "?",
) -> tuple[str, tuple[object, ...]]:
    pieces = []
    values = []
    position = 0
    while token := _SQL_TOKEN.search(statement, position):
        start, end = token.span()
        pieces.append(statement[position:start])
        if token.group() == "/*":
            depth = 1
            while depth and (delimiter := _COMMENT_DELIMITER.search(statement, end)):
                depth += 1 if delimiter.group() == "/*" else -1
                end = delimiter.end()
            if depth:
                end = len(statement)
        name = token.group("parameter")
        if name is None:
            pieces.append(statement[start:end])
        else:
            if name not in parameters:
                raise KeyError(f"missing SQL parameter: {name}")
            pieces.append(placeholder)
            values.append(parameters[name])
        position = end
    pieces.append(statement[position:])
    return "".join(pieces), tuple(values)


def _close_resources(cursor: Any, connection: Any, *, suppress: bool) -> None:
    failure = None
    for resource in (cursor, connection):
        if resource is None:
            continue
        try:
            resource.close()
        except Exception as error:
            if failure is None:
                failure = error
    if failure is not None:
        if not suppress:
            raise failure
        LOGGER.warning("SQL resource cleanup failed")
