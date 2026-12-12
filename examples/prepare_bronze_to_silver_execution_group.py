"""Prepare a Silver group from current control tables; no Silver data writes yet.

Apply init/control_plane/004_silver_preparation.sql and register Silver configurations first.
Select an execution group, explicit BRONZE_TO_SILVER_CONFIG_IDS or both.
Supply CONTROL_PLANE_CONNECTION_STRING.
Optional: UPSTREAM_BRONZE_RUN_ID, IGNORE_DEPENDENCIES (default false), VERBOSE. Without configured dependencies, no upstream Run is required (e.g. S3 Bronze).

A Fabric notebook can call main() without Python arguments. Its printed JSON is a preparation
summary, not a Silver completion result. Notebook parameter/exit-value wiring belongs to deployment.
"""

from __future__ import annotations

import os
from typing import Annotated

from pydantic import Json, BaseModel, ConfigDict, Field, Secret, StringConstraints

from enterprise_fabric_framework.consumer.delivery import PreparedSilverExecutionGroup
from enterprise_fabric_framework.control_plane import SilverControlPlaneManager

NonBlankText = Annotated[str, StringConstraints(strict=True, min_length=1, pattern=r"\S")]


class SilverExecutionGroupSettings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)

    execution_group_id: NonBlankText | None = Field(
        default=None, alias="EXECUTION_GROUP_ID", max_length=128,
    )
    config_ids: Json[tuple[str, ...]] | tuple[str, ...] | None = Field(
        default=None, alias="BRONZE_TO_SILVER_CONFIG_IDS",
    )
    mode: str = Field(default="DEV_LOCAL_SQL", alias="CONTROL_PLANE_MODE")
    upstream_bronze_run_id: NonBlankText | None = Field(
        default=None, alias="UPSTREAM_BRONZE_RUN_ID", max_length=128,
    )
    ignore_dependencies: bool = Field(default=False, alias="IGNORE_DEPENDENCIES")
    verbose: bool = Field(default=True, alias="VERBOSE")
    control_plane_connection_string: Secret[NonBlankText] = Field(
        alias="CONTROL_PLANE_CONNECTION_STRING",
    )


def build_dependencies(settings: SilverExecutionGroupSettings) -> SilverControlPlaneManager:
    """Replace the manager here when adapting to company-owned control tables."""

    return SilverControlPlaneManager.from_connection_string(
        settings.mode, settings.control_plane_connection_string.get_secret_value(),
    )


def prepare_execution_group(
    settings: SilverExecutionGroupSettings,
    manager: SilverControlPlaneManager,
) -> PreparedSilverExecutionGroup:
    """Standard preparation workflow; component choices live in build_dependencies."""

    return manager.prepare_execution(
        settings.execution_group_id,
        bronze_to_silver_config_ids=settings.config_ids,
        upstream_bronze_run_id=settings.upstream_bronze_run_id,
        ignore_dependencies=settings.ignore_dependencies,
        verbose=settings.verbose,
    )


def main() -> None:
    settings = SilverExecutionGroupSettings.model_validate(os.environ)
    prepared = prepare_execution_group(settings, build_dependencies(settings))
    print(prepared.to_json())


if __name__ == "__main__":
    main()
