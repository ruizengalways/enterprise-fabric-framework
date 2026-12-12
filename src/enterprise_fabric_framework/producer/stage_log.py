"""Per-invocation timings for explicit Bronze calls. Only pass bounded operational metadata."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
import logging
import re
from time import monotonic
from urllib.parse import quote


class StageLog:
    """Keep the current stage and timer local to one group or table."""

    def __init__(self, logger: logging.Logger, run_id: str = "-", config_id: str = "-"):
        self.logger = logger
        self.run_id = run_id
        self.config_id = config_id
        self.batch_ref: str | None = None
        self.stage = ""
        self.started = monotonic()
        self.check_started = self.started

    def _emit(self, status: str, **fields: object) -> None:
        level = logging.ERROR if status == "FAILED" else logging.INFO
        if not self.logger.isEnabledFor(level):
            return
        utc = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        elapsed = int((monotonic() - self.started) * 1000)
        details = "".join(f" {key}={value}" for key, value in fields.items() if value is not None)
        self.logger.log(
            level, "utc=%s run=%s config=%s batch=%s stage=%s status=%s%s elapsed_ms=%d",
            utc, quote(self.run_id, safe=""), quote(self.config_id, safe=""),
            self.batch_ref or "-", self.stage, status, details, elapsed,
        )

    def start(self, stage: str, **fields: object) -> None:
        self.stage = stage
        self.started = monotonic()
        self._emit("STARTED", **fields)

    def done(self, **fields: object) -> None:
        self._emit("SUCCEEDED", **fields)

    def checked(self, outcome: str, *, blocked: bool, **fields: object) -> None:
        if blocked:
            self.check_started = self.started
        self._emit("BLOCKED" if blocked else "SUCCEEDED", outcome=outcome, **fields)

    def skip(self, stage: str, reason: str) -> None:
        self.stage = stage
        self.started = monotonic()
        self._emit("SKIPPED", reason=reason)

    def fail(self, error: Exception, code: str, *, stage: str | None = None, **fields: object) -> None:
        if stage and stage != self.stage:
            # A blocking check raises after its SQL evidence has been persisted.
            if self.stage.startswith("RECORD_"):
                self.started = self.check_started
            self.stage = stage
        safe_code = code if re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) else "UNCLASSIFIED_ERROR"
        self._emit("FAILED", **fields, code=safe_code, error_type=type(error).__name__)

    @contextmanager
    def step(self, stage: str, **fields: object) -> Iterator[None]:
        """Time a call whose exceptions propagate to the launcher."""
        self.start(stage)
        try:
            yield
        except Exception as error:
            self.fail(error, f"{stage}_FAILED")
            raise
        self.done(**fields)
