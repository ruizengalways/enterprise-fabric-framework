"""Storage-independent preparation contract for Bronze-to-Silver workflows."""

from abc import abstractmethod

from enterprise_fabric_framework.consumer.delivery import PreparedSilverExecutionGroup

from .base import ControlPlaneManager


class SilverControlPlaneManager(ControlPlaneManager):
    """Own Silver configuration and optional upstream execution checks."""

    @abstractmethod
    def prepare_execution(
        self,
        execution_group_id: str,
        *,
        upstream_bronze_run_id: str | None = None,
        ignore_dependencies: bool = False,
        verbose: bool = True,
        save_snapshot: bool = True,
    ) -> PreparedSilverExecutionGroup:
        """Prepare a fresh Run; dependencies constrain readiness, not input data boundaries."""

        raise NotImplementedError


__all__ = ["SilverControlPlaneManager"]
