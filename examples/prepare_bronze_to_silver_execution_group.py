"""Prepare a Silver group from current control tables; no Silver data writes yet.

Apply sql/control_plane/003_silver_preparation.sql and register Silver configurations first.
Required settings: EXECUTION_GROUP_ID, CONTROL_PLANE_CONNECTION_STRING.
Optional: UPSTREAM_BRONZE_RUN_ID, IGNORE_DEPENDENCIES (default false), VERBOSE,
SAVE_SNAPSHOT. Without configured dependencies, no upstream Run is required (e.g. S3 Bronze).

A Fabric notebook can call main() without Python arguments. Its printed JSON is a preparation
summary, not a Silver completion result. Notebook parameter/exit-value wiring belongs to deployment.
"""

from __future__ import annotations

import os
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, Secret, StringConstraints

from enterprise_fabric_framework.connector import FabricSqlDatabase
from enterprise_fabric_framework.consumer.delivery import PreparedSilverExecutionGroup
from enterprise_fabric_framework.control_plane import (
    SilverControlPlaneManager,
    SqlSilverControlPlaneManager,
)

NonBlankText = Annotated[str, StringConstraints(strict=True, min_length=1, pattern=r"\S")]


class SilverExecutionGroupSettings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)

    execution_group_id: NonBlankText = Field(alias="EXECUTION_GROUP_ID", max_length=128)
    upstream_bronze_run_id: NonBlankText | None = Field(
        default=None, alias="UPSTREAM_BRONZE_RUN_ID", max_length=128,
    )
    ignore_dependencies: bool = Field(default=False, alias="IGNORE_DEPENDENCIES")
    verbose: bool = Field(default=True, alias="VERBOSE")
    save_snapshot: bool = Field(default=True, alias="SAVE_SNAPSHOT")
    control_plane_connection_string: Secret[NonBlankText] = Field(
        alias="CONTROL_PLANE_CONNECTION_STRING",
    )


def build_dependencies(settings: SilverExecutionGroupSettings) -> SilverControlPlaneManager:
    """Replace the manager here when adapting to company-owned control tables."""

    return SqlSilverControlPlaneManager(
        FabricSqlDatabase(settings.control_plane_connection_string.get_secret_value()).connect,
    )


def prepare_execution_group(
    settings: SilverExecutionGroupSettings,
    manager: SilverControlPlaneManager,
) -> PreparedSilverExecutionGroup:
    """Standard preparation workflow; component choices live in build_dependencies."""

    return manager.prepare_execution(
        settings.execution_group_id,
        upstream_bronze_run_id=settings.upstream_bronze_run_id,
        ignore_dependencies=settings.ignore_dependencies,
        verbose=settings.verbose,
        save_snapshot=settings.save_snapshot,
    )


def main() -> None:
    settings = SilverExecutionGroupSettings.model_validate(os.environ)
    prepared = prepare_execution_group(settings, build_dependencies(settings))
    print(prepared.to_json())


if __name__ == "__main__":
    main()
