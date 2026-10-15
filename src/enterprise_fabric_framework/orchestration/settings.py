"""Validated Bronze invocation settings from deployment mappings or environment values."""

from __future__ import annotations

from collections.abc import Mapping
import json
from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel, ConfigDict, Field, Secret, StringConstraints, field_validator, model_validator,
)

from enterprise_fabric_framework.producer_api import ProducerExecutionSpec

NonBlankText = Annotated[str, StringConstraints(strict=True, min_length=1, pattern=r"\S")]
ConfigId = Annotated[NonBlankText, Field(max_length=128)]


class BronzeExecutionSettings(BaseModel):
    """Choose a group, explicit configuration IDs, or a subset within a group."""

    model_config = ConfigDict(
        frozen=True, extra="ignore", hide_input_in_errors=True, populate_by_name=True,
    )

    config_source: Literal["control_table", "inline"] = Field(
        default="control_table", alias="CONFIG_SOURCE",
    )
    inline_configurations: dict[ConfigId, ProducerExecutionSpec] | None = Field(
        default=None, alias="INLINE_CONFIGURATIONS", min_length=1,
    )
    execution_group_id: ConfigId | None = Field(default=None, alias="EXECUTION_GROUP_ID")
    source_to_bronze_config_ids: tuple[ConfigId, ...] | None = Field(
        default=None, alias="SOURCE_TO_BRONZE_CONFIG_IDS", min_length=1,
    )
    worker_id: NonBlankText = Field(alias="WORKER_ID", max_length=80)
    verbose: bool = Field(default=True, alias="VERBOSE")
    save_snapshot: bool = Field(default=True, alias="SAVE_SNAPSHOT")
    lease_renewal_interval_seconds: float = Field(
        default=120.0, alias="LEASE_RENEWAL_INTERVAL_SECONDS", gt=0, allow_inf_nan=False,
    )

    @field_validator("inline_configurations", mode="before")
    @classmethod
    def parse_inline_configurations(cls, value: Any) -> Any:
        if isinstance(value, str):
            def unique_object(pairs):
                result = {}
                for key, item in pairs:
                    if key in result:
                        raise ValueError("duplicate key in inline configuration JSON")
                    result[key] = item
                return result

            try:
                value = json.loads(value, object_pairs_hook=unique_object)
            except ValueError:
                raise ValueError("INLINE_CONFIGURATIONS must be a JSON object with unique keys") from None
            if not isinstance(value, dict):
                raise ValueError("INLINE_CONFIGURATIONS must be a JSON object")
        return value

    @field_validator("source_to_bronze_config_ids", mode="before")
    @classmethod
    def parse_config_ids(cls, value: Any) -> Any:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                raise ValueError("configuration IDs must be a JSON array") from None
            if not isinstance(value, list):
                raise ValueError("configuration IDs must be a JSON array")
        return value

    @field_validator("source_to_bronze_config_ids")
    @classmethod
    def reject_duplicates(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        if value is not None and len(set(value)) != len(value):
            raise ValueError("configuration IDs must be unique")
        return value

    @model_validator(mode="after")
    def require_selection(self) -> Self:
        if self.config_source == "control_table":
            if self.inline_configurations is not None:
                raise ValueError("INLINE_CONFIGURATIONS requires CONFIG_SOURCE=inline")
            if self.execution_group_id is None and self.source_to_bronze_config_ids is None:
                raise ValueError("provide EXECUTION_GROUP_ID or SOURCE_TO_BRONZE_CONFIG_IDS")
        elif self.execution_group_id is not None or self.source_to_bronze_config_ids is not None:
            raise ValueError("inline mode cannot select EXECUTION_GROUP_ID or SOURCE_TO_BRONZE_CONFIG_IDS")
        return self

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> Self:
        """Parse a dict or os.environ; never read ambient environment inside the model."""

        return cls.model_validate(values)


class SqlBronzeExecutionSettings(BronzeExecutionSettings):
    """Additional startup values for the default SQL manager composition."""

    control_plane_connection_string: Secret[NonBlankText] = Field(
        alias="CONTROL_PLANE_CONNECTION_STRING",
    )
    commit_metadata_enabled: bool = Field(default=False, alias="COMMIT_METADATA_ENABLED")
    cursor_lease_enabled: bool = Field(default=True, alias="CURSOR_LEASE_ENABLED")


__all__ = ["BronzeExecutionSettings", "SqlBronzeExecutionSettings"]
