"""SQL-backed Silver preparation, without a Silver business-data runtime."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
import json
import logging
from typing import Any
from uuid import uuid4

from enterprise_fabric_framework.consumer.delivery import (
    BronzeToSilverConfig,
    PreparedSilverExecution,
    PreparedSilverExecutionGroup,
)
from enterprise_fabric_framework.contracts import canonical_json

from ..source_to_bronze_control_plane.core import validate_selection
from ..connection_factory import (
    fabric_device_code_connection_factory,
    fabric_notebook_connection_factory,
    local_sql_connection_factory,
)
from ..sql_executor import SqlExecutor

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SilverSqlStatements:
    """Deployment-overridable SQL projections and atomic allocation."""

    load_configuration: str
    load_dependencies: str
    load_upstream_results: str
    allocate_execution: str


def default_silver_sql() -> SilverSqlStatements:
    return SilverSqlStatements(
        load_configuration="""
SELECT c.bronze_to_silver_config_id, c.dataset_id,
       c.bronze_relation_ref, c.silver_relation_ref, c.checkpoint_ref, c.load_strategy
FROM metadata.bronze_to_silver_config c
WHERE c.enabled=1
  AND (:execution_group_id IS NULL OR EXISTS (
      SELECT 1 FROM metadata.execution_group g WHERE g.execution_group_id=c.execution_group_id
      AND g.execution_group_id=:execution_group_id AND g.enabled=1))
  AND (:config_ids_json IS NULL OR c.bronze_to_silver_config_id IN
      (SELECT value FROM OPENJSON(:config_ids_json)))
ORDER BY c.bronze_to_silver_config_id
""",
        load_dependencies="""
SELECT d.bronze_to_silver_config_id, d.source_to_bronze_config_id
FROM metadata.bronze_to_silver_dependency d
WHERE d.bronze_to_silver_config_id IN (SELECT value FROM OPENJSON(:config_ids_json))
ORDER BY d.bronze_to_silver_config_id, d.source_to_bronze_config_id
""",
        load_upstream_results="""
SELECT b.source_to_bronze_config_id, b.status
FROM control.pipeline_run p
JOIN control.source_to_bronze_run b ON b.pipeline_run_id=p.pipeline_run_id
WHERE p.pipeline_run_id=:pipeline_run_id AND p.completed_at IS NOT NULL
""",
        allocate_execution="""
DECLARE @payload nvarchar(max)=:payload_json;
DECLARE @run_id nvarchar(128)=JSON_VALUE(@payload,'$.pipeline_run_id');
INSERT control.pipeline_run (pipeline_run_id, execution_group_id, status)
VALUES (@run_id, JSON_VALUE(@payload,'$.execution_group_id'), N'PREPARED');
INSERT control.silver_run (pipeline_run_id, bronze_to_silver_config_id, status,
                          upstream_bronze_run_id, ignore_dependencies,
                          execution_spec_json, dependency_config_ids_json, blocked_dependency_ids_json)
SELECT @run_id, config_id, status, JSON_VALUE(@payload,'$.upstream_bronze_run_id'),
       CONVERT(bit, JSON_VALUE(@payload,'$.ignore_dependencies')), execution_spec, dependency_ids, blocked_ids
FROM OPENJSON(@payload,'$.executions') WITH (
    config_id nvarchar(128) '$.config.bronze_to_silver_config_id',
    status nvarchar(32) '$.status',
    execution_spec nvarchar(max) '$.config' AS JSON,
    dependency_ids nvarchar(max) '$.config.dependency_config_ids' AS JSON,
    blocked_ids nvarchar(max) '$.blocked_dependency_ids' AS JSON
);
""",
    )


class SilverControlPlaneManager:
    """Load current Silver metadata, check explicit dependencies, and persist preparation."""

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        statements: SilverSqlStatements | None = None,
    ) -> None:
        self._sql = SqlExecutor(connection_factory)
        self._statements = statements or default_silver_sql()

    @classmethod
    def from_connection_string(cls, mode: str, connection_string: str) -> SilverControlPlaneManager:
        factories = {
            "FABRIC": fabric_notebook_connection_factory,
            "DEV_FABRIC_SQL": fabric_device_code_connection_factory,
            "DEV_LOCAL_SQL": local_sql_connection_factory,
        }
        if mode not in factories:
            raise ValueError(f"Unsupported control-plane mode {mode!r}")
        return cls(factories[mode](connection_string))

    def prepare_execution(
        self,
        execution_group_id: str | None = None,
        *,
        bronze_to_silver_config_ids: Sequence[str] | None = None,
        upstream_bronze_run_id: str | None = None,
        ignore_dependencies: bool = False,
        verbose: bool = True,
    ) -> PreparedSilverExecutionGroup:
        """Prepare each enabled Silver consumer and persist its readiness decision.

        Args:
            execution_group_id: Group containing the Silver configurations.
            upstream_bronze_run_id: Completed Bronze Run to evaluate for dependencies.
            ignore_dependencies: Explicitly bypass dependency checks and audit the choice.
            verbose: Log the resulting readiness decisions.

        Returns:
            A shared Silver Run and each consumer's READY or SKIPPED decision.

        Raises:
            ValueError: The group, upstream ID, or dependency input is invalid.
            LookupError: The group has no active consumers or the upstream Run is unavailable.

        Example:
            >>> group = manager.prepare_execution("crm_daily", upstream_bronze_run_id="pipeline-001")
            >>> [(item.config.bronze_to_silver_config_id, item.status) for item in group.executions]
            [('customer_silver', 'READY')]
        """
        requested = validate_selection(
            execution_group_id, bronze_to_silver_config_ids, ids_field="bronze_to_silver_config_ids",
        )
        if upstream_bronze_run_id is not None and (
            not isinstance(upstream_bronze_run_id, str)
            or not upstream_bronze_run_id.strip()
            or len(upstream_bronze_run_id) > 128
        ):
            raise ValueError("upstream_bronze_run_id must be nonblank and at most 128 characters")
        if any(type(value) is not bool for value in (ignore_dependencies, verbose)):
            raise ValueError("preparation flags must be booleans")
        parameters = {
            "execution_group_id": execution_group_id,
            "config_ids_json": canonical_json(requested) if requested is not None else None,
        }
        rows = self._sql.fetch_all(self._statements.load_configuration, parameters)
        if not rows:
            raise LookupError("execution group has no enabled Silver configurations")
        selected_ids = [str(row["bronze_to_silver_config_id"]) for row in rows]
        if requested is not None and set(requested) != set(selected_ids):
            raise LookupError("requested Silver configurations are missing, disabled, or outside the group")
        dependency_rows = self._sql.fetch_all(
            self._statements.load_dependencies,
            {**parameters, "config_ids_json": canonical_json(selected_ids)},
        )
        dependencies: dict[str, list[str]] = {}
        for row in dependency_rows:
            dependencies.setdefault(str(row["bronze_to_silver_config_id"]), []).append(
                str(row["source_to_bronze_config_id"])
            )
        configs = tuple(
            BronzeToSilverConfig.model_validate(
                {
                    **row,
                    "dependency_config_ids": dependencies.get(
                        str(row["bronze_to_silver_config_id"]), []
                    ),
                }
            )
            for row in rows
        )
        ids = [config.bronze_to_silver_config_id for config in configs]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate Silver configuration IDs")
        if set(dependencies) - set(ids):
            raise ValueError("dependency references an unselected Silver configuration")
        requires_upstream = any(config.dependency_config_ids for config in configs)
        succeeded: set[str] = set()
        if requires_upstream and not ignore_dependencies:
            if upstream_bronze_run_id is None:
                raise ValueError("upstream_bronze_run_id is required for configured dependencies")
            results = self._sql.fetch_all(
                self._statements.load_upstream_results,
                {"pipeline_run_id": upstream_bronze_run_id},
            )
            if not results:
                raise LookupError("upstream Bronze Run does not exist or has not completed")
            succeeded = {
                str(row["source_to_bronze_config_id"])
                for row in results
                if row["status"] in ("SUCCEEDED", "SUCCEEDED_WITH_WARNINGS")
            }
        executions = []
        for config in configs:
            blocked = (
                ()
                if ignore_dependencies
                else tuple(
                    dependency
                    for dependency in config.dependency_config_ids
                    if dependency not in succeeded
                )
            )
            executions.append(
                PreparedSilverExecution(
                    config=config,
                    status="SKIPPED" if blocked else "READY",
                    blocked_dependency_ids=blocked,
                )
            )
        prepared = PreparedSilverExecutionGroup(
            pipeline_run_id=f"silver-{uuid4().hex}",
            execution_group_id=execution_group_id,
            upstream_bronze_run_id=upstream_bronze_run_id,
            ignore_dependencies=ignore_dependencies,
            executions=tuple(executions),
        )
        # Both inserts commit together through SqlExecutor; no preparation is published on failure.
        # SQL persists each nested config, not the group or execution wrappers.
        payload = prepared.model_dump(
            mode="json", exclude={"schema_version": True, "executions": {"__all__": {"schema_version"}}},
        )
        # SQL CONVERT(bit, ...) expects 0/1 rather than JSON boolean text.
        payload["ignore_dependencies"] = int(ignore_dependencies)
        self._sql.execute(
            self._statements.allocate_execution,
            {
                "payload_json": canonical_json(payload),
            },
        )
        if verbose:
            LOGGER.info(
                "Prepared Silver Run %s: %s",
                prepared.pipeline_run_id,
                json.dumps(
                    {
                        item.config.bronze_to_silver_config_id: item.status
                        for item in prepared.executions
                    }
                ),
            )
        return prepared


__all__ = ["SilverSqlStatements", "SilverControlPlaneManager", "default_silver_sql"]
