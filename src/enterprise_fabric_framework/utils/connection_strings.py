"""Remove credentials from SQL Server connection strings for display."""

import re

_FIELD = re.compile(
    r"(?P<prefix>(?P<name>[^=;]+?)\s*=\s*)"
    r"(?P<value>\{(?:[^}]|\}\})*\}|\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'|[^;]*)"
)
_SECRET_FIELDS = {"password", "pwd", "access token", "access_token", "accesstoken"}


def redact_connection_string(connection_string: str) -> str:
    """Mask password and access-token fields, including values containing semicolons."""

    def redact(match: re.Match[str]) -> str:
        if match["name"].strip().casefold() in _SECRET_FIELDS:
            return match["prefix"] + "***"
        return match[0]

    return _FIELD.sub(redact, connection_string)
