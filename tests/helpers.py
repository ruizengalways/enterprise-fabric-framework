from __future__ import annotations

from types import SimpleNamespace

from enterprise_fabric_framework.producer_api import (
    PreparedBronzeExecution,
    ProducerExecutionSpec,
    SourceBoundary,
)
from enterprise_fabric_framework.quality import FrozenQualityRule
from enterprise_fabric_framework.reconciliation import FrozenReconciliationRule
from enterprise_fabric_framework.schema import (
    FrozenSchemaColumn,
    FrozenSchemaPolicy,
    SchemaMode,
)


def execution_template(*, read_mode: str = "FULL"):
    watermark = read_mode == "WATERMARK"
    return SimpleNamespace(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        contract_version=1,
        source_reader="partner_share",
        bronze_writer_ref="delta_event_log@1",
        source_ref="share.crm.customer",
        bronze_relation_ref="bronze.crm_customer_v1",
        read_mode=read_mode,
        capture_method_ref="watermark@1" if watermark else "full@1",
        watermark_column="modified_at" if watermark else None,
        boundary=SourceBoundary(
            source_version=17,
            source_boundary_ref="delta-sharing://share.crm.customer#17",
            lower_bound="2026-09-01T00:00:00Z" if watermark else None,
            upper_bound="2026-09-02T00:00:00Z" if watermark else None,
        ),
        schema_policy=FrozenSchemaPolicy(
            schema_ref="schema.crm_customer@1",
            mode=SchemaMode.STRICT,
            columns=(FrozenSchemaColumn(name="customer_id", data_type="bigint", nullable=False),),
        ),
        quality_rules=(
            FrozenQualityRule(
                rule_id="customer-id-not-null",
                capability_ref="not_null@1",
                rule_order=1,
                column_names=("customer_id",),
            ),
        ),
        reconciliation_rules=(
            FrozenReconciliationRule(
                rule_id="source-target-count",
                capability_ref="row_count_balance@1",
                rule_order=1,
            ),
        ),
        cursor=SimpleNamespace(
            cursor_schema_ref="cursor.source_version@1",
            cursor_payload={"source_version": 16},
            row_version=3,
        ),
        lease_resource_keys=("cursor:producer-101",) if watermark else (),
    )


def prepared_execution(plan) -> PreparedBronzeExecution:
    return PreparedBronzeExecution(
        pipeline_run_id=plan.pipeline_run_id,
        source_to_bronze_config_id=plan.source_to_bronze_config_id,
        execution_spec=ProducerExecutionSpec(
            source_reader=plan.source_reader,
            bronze_writer_ref=plan.bronze_writer_ref,
            source_ref=plan.source_ref,
            bronze_relation_ref=plan.bronze_relation_ref,
            read_mode=plan.read_mode,
            capture_method_ref=plan.capture_method_ref,
            watermark_column=plan.watermark_column,
            boundary=plan.boundary,
            schema_policy=plan.schema_policy,
            quality_rules=plan.quality_rules,
            reconciliation_rules=plan.reconciliation_rules,
            lease_resource_keys=plan.lease_resource_keys,
        ),
    )
