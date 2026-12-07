"""Load a complete Bronze SQL profile from an explicitly selected directory."""

import logging
from pathlib import Path
import re

COMMON_SQL_STATEMENTS_DIRECTORY = Path(__file__).resolve().with_name("sql_statements") / "common"

LOGGER = logging.getLogger(__name__)
_OPERATION_NAME = re.compile(r"[a-z][a-z0-9_]*")


def load_sql_statements(sql_statements_directory: str | Path) -> dict[str, str]:
    """Read immediately contained SQL files keyed by their filename stems.

    Args:
        sql_statements_directory: Directory with the complete Bronze SQL profile.

    Returns:
        A new dictionary of bound SQL operations.

    Raises:
        ValueError: The directory or its SQL files do not define a valid profile.
    """
    if sql_statements_directory is None or (
        isinstance(sql_statements_directory, str) and not sql_statements_directory.strip()
    ):
        raise ValueError("sql_statements_directory must be a nonblank directory path")
    directory = Path(sql_statements_directory).resolve()
    if not directory.is_dir():
        raise ValueError(f"SQL profile directory does not exist: {directory}")
    statements = {}
    for entry in sorted(directory.iterdir(), key=lambda item: item.name):
        if not entry.is_file() or not entry.name.lower().endswith(".sql"):
            continue
        name = entry.name[:-4]
        statement = entry.read_text(encoding="utf-8").strip()
        if not _OPERATION_NAME.fullmatch(name) or name in statements:
            raise ValueError(f"invalid or repeated SQL operation: {entry.name}")
        if not statement:
            raise ValueError(f"blank SQL statement: {entry.name}")
        statements[name] = statement
    if not statements:
        raise ValueError(f"SQL profile contains no operation files: {directory}")
    required = {
        entry.stem for entry in COMMON_SQL_STATEMENTS_DIRECTORY.iterdir()
        if entry.name.endswith(".sql")
    }
    missing = required - statements.keys()
    if missing:
        raise ValueError("SQL profile is missing operations: " + ", ".join(sorted(missing)))
    LOGGER.info(
        "Loaded Bronze SQL profile from %s with %d operations: %s",
        directory,
        len(statements),
        ", ".join(statements),
    )
    return statements
