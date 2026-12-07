"""Read bounded PostgreSQL WAL changes from a development logical replication slot."""

from __future__ import annotations

import re
from typing import Any

from .connection_health import ConnectionHealth, ConnectionHealthStatus
from .reader import DataFrame, SourceReader


_SLOT_NAME = re.compile(r"[a-z0-9_]{1,63}")
_TABLE_NAME = re.compile(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}")
_LSN = re.compile(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}")


class PostgresCdcReader(SourceReader):
    """Use Spark JDBC to peek at a dedicated PostgreSQL ``test_decoding`` slot."""

    supported_capture_modes = {"cdc": "read_changes"}

    def __init__(
        self, spark: Any, *, url: str, username: str, password: str, slot_name: str,
    ) -> None:
        if not _SLOT_NAME.fullmatch(slot_name):
            raise ValueError("invalid PostgreSQL replication slot name")
        self._spark = spark
        self._jdbc_options = {
            "url": url,
            "user": username,
            "password": password,
            "driver": "org.postgresql.Driver",
        }
        self._slot_name = slot_name

    def health(self) -> ConnectionHealth:
        """Check the PostgreSQL connection independently of the replication slot."""
        try:
            row = self._query("SELECT 1 AS healthy").first()
            if row is None or row[0] != 1:
                raise RuntimeError("PostgreSQL health query did not return 1")
        except Exception as error:
            return ConnectionHealth(
                type(self).__name__, ConnectionHealthStatus.UNHEALTHY, detail=type(error).__name__,
            )
        return ConnectionHealth(type(self).__name__, ConnectionHealthStatus.HEALTHY)

    def current_lsn(self) -> str:
        """Capture the latest flushed WAL position as a fixed upper boundary."""
        return self._query("SELECT pg_current_wal_flush_lsn()::text AS lsn").first().lsn

    def read_changes(
        self, table_name: str, *, until_lsn: str, after_lsn: str | None = None,
    ) -> DataFrame:
        """Read row changes through ``until_lsn``, exclusively after ``after_lsn`` if given.

        The dedicated slot must use ``test_decoding``. Reads never advance it. Use
        ``commit_position`` and ``change_sequence`` to order events and to identify them within
        this source. ``change_data`` keeps the decoded PostgreSQL row image as text.
        """
        lower, upper = self._validate_read_changes(table_name, until_lsn=until_lsn, after_lsn=after_lsn)
        slot = self._query(f"""
            SELECT confirmed_flush_lsn::text AS confirmed_lsn,
                   pg_current_wal_flush_lsn()::text AS flushed_lsn
            FROM pg_replication_slots
            WHERE slot_name = '{self._slot_name}' AND plugin = 'test_decoding'
              AND database = current_database() AND confirmed_flush_lsn IS NOT NULL
        """).first()
        if slot is None:
            raise ValueError("a test_decoding slot in the configured database is required")

        confirmed = _lsn_position(slot.confirmed_lsn)
        lower = confirmed if lower is None else lower
        if not confirmed <= lower <= upper <= _lsn_position(slot.flushed_lsn):
            raise ValueError("CDC bounds must be ordered and within the slot's retained, flushed WAL")

        prefix = f"table {table_name}: "
        # BEGIN and COMMIT delimit each transaction, even when several changes share one WAL LSN.
        return self._query(f"""
            WITH decoded AS (
                SELECT *, count(*) FILTER (WHERE starts_with(data, 'BEGIN '))
                    OVER (ORDER BY ordinal) AS transaction_group
                FROM pg_logical_slot_peek_changes(
                    '{self._slot_name}', '{until_lsn}'::pg_lsn, NULL,
                    'skip-empty-xacts', '1'
                ) WITH ORDINALITY AS log(change_lsn, transaction_id, data, ordinal)
            ), positioned AS (
                SELECT *, first_value(change_lsn) OVER (
                    PARTITION BY transaction_group ORDER BY ordinal DESC
                ) AS commit_lsn,
                row_number() OVER (
                    PARTITION BY transaction_group ORDER BY ordinal
                ) - 1 AS change_sequence
                FROM decoded
            ), changes AS (
                SELECT commit_lsn, (commit_lsn - '0/0'::pg_lsn)::numeric(20, 0) AS commit_position,
                       change_sequence, change_lsn, transaction_id,
                       substring(data FROM {len(prefix) + 1}) AS change_data
                FROM positioned WHERE starts_with(data, '{prefix}')
            )
            SELECT commit_lsn::text, commit_position, change_sequence,
                   change_lsn::text, transaction_id::text,
                   split_part(change_data, ':', 1) AS operation, change_data
            FROM changes WHERE commit_position > {lower} AND commit_position <= {upper}
        """)

    def _validate_read_changes(
        self, table_name: str, *, until_lsn: str, after_lsn: str | None = None,
    ) -> tuple[int | None, int]:
        if not isinstance(table_name, str) or not _TABLE_NAME.fullmatch(table_name):
            raise ValueError("table_name must be a lowercase schema.table identifier")
        upper = _lsn_position(until_lsn)
        lower = _lsn_position(after_lsn) if after_lsn is not None else None
        if lower is not None and lower > upper:
            raise ValueError("CDC bounds must be ordered")
        return lower, upper

    def _query(self, sql: str) -> DataFrame:
        return self._spark.read.format("jdbc").options(**self._jdbc_options, query=sql).load()


def _lsn_position(lsn: str) -> int:
    if not isinstance(lsn, str) or not _LSN.fullmatch(lsn):
        raise ValueError("invalid PostgreSQL WAL position")
    high, low = lsn.split("/")
    return (int(high, 16) << 32) + int(low, 16)
