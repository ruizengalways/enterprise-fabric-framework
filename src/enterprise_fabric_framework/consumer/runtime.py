"""Public runtime for Bronze-to-Silver consumer invocations."""

from __future__ import annotations

from dataclasses import dataclass

from enterprise_fabric_framework.consumer.delivery import SilverRunRequest
from enterprise_fabric_framework.contracts import RunResult


@dataclass(frozen=True, slots=True)
class ConsumerRuntimeDependencies:
    """Deferred bindings; concrete Silver control contracts are outside this milestone."""

    control_plane: object


class ConsumerRuntime:
    """Runs one frozen consumer query through Structured Streaming."""

    def __init__(self, dependencies: ConsumerRuntimeDependencies) -> None:
        self._dependencies = dependencies

    def run(self, request: SilverRunRequest) -> RunResult:
        """Execute one frozen consumer request."""

        raise NotImplementedError


__all__ = ["ConsumerRuntime", "ConsumerRuntimeDependencies"]
