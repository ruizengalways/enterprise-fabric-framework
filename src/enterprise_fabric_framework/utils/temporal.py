"""Driver-side UTC timestamp validation for configuration and evidence."""

from datetime import datetime, timezone


def utc_timestamp(value: object) -> datetime:
    """Parse an explicitly zoned timestamp and normalize it to UTC."""
    if not isinstance(value, (str, datetime)):
        raise ValueError("watermark must be an ISO timestamp with an explicit timezone")
    timestamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("watermark must have an explicit timezone")
    return timestamp.astimezone(timezone.utc)
