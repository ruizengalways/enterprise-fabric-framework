"""Background checkpoint lease renewal for batch entry points."""

import threading
from collections.abc import Callable


class CheckpointLeaseRenewalError(RuntimeError):
    """A background renewal failed while processing a claimed checkpoint."""


class CheckpointLeaseHeartbeat:
    """Start periodic renewal for a checkpoint the caller has already claimed."""

    def __init__(self, renew: Callable[[], None], interval_seconds: float) -> None:
        self._renew = renew
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._failure: Exception | None = None
        self._thread = threading.Thread(
            target=self._run, name="checkpoint-lease-renewal", daemon=True,
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            try:
                self._renew()
            except Exception as error:
                if not self._stop.is_set():
                    self._failure = error
                return

    def stop_and_check(self) -> None:
        """Request shutdown and report any recorded renewal error."""
        self._stop.set()
        self._thread.join(timeout=min(self._interval_seconds + 1.0, 5.0))
        self.raise_if_failed()

    def raise_if_failed(self) -> None:
        """Surface a renewal error on the thread running the entry point."""
        if self._failure is not None:
            raise CheckpointLeaseRenewalError("Checkpoint lease renewal failed") from self._failure
