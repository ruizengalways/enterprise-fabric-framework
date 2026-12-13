"""Launch PostgreSQL Bronze and optionally the Silver preparation prototype."""

import argparse
import json
import os
from functools import partial

from enterprise_fabric_framework.control_plane import SilverControlPlaneManager
from enterprise_fabric_framework.orchestration.parent import PipelineRequest, PipelineResult, run_parent
from enterprise_fabric_framework.utils.environment import load_environment
from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import bronze_features, ingest_postgresql


def run_pipeline(
    request: PipelineRequest, *, enable_schema: bool | str | None = None,
    enable_dq: bool | str | None = None, enable_reconciliation: bool | str | None = None,
    enable_staging: bool | str | None = None, staging_root: str | None = None,
) -> PipelineResult:
    """Run Bronze from a notebook. Silver modes invoke the preparation prototype."""
    load_environment(os.environ.get("EFB_ENV_FILE"))

    features = None
    if request.run_mode != "silver_only":
        features = bronze_features(
            os.environ, enable_schema=enable_schema, enable_dq=enable_dq,
            enable_reconciliation=enable_reconciliation, enable_staging=enable_staging,
            staging_root=staging_root,
        )

    def prepare_silver(**selection):
        manager = SilverControlPlaneManager.from_connection_string(
            os.environ.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL"),
            os.environ.get("CONTROL_PLANE_CONNECTION_STRING", ""),
        )
        return manager.prepare_execution(**selection)

    return run_parent(
        request,
        run_bronze=partial(ingest_postgresql, features=features),
        prepare_silver=prepare_silver,
    )


def cli() -> None:
    load_environment(os.environ.get("EFB_ENV_FILE"))
    env = os.environ

    def config_ids(value: str):
        ids = json.loads(value)
        if not isinstance(ids, list):
            raise argparse.ArgumentTypeError("config IDs must be a JSON array")
        return ids

    parser = argparse.ArgumentParser(description=__doc__)
    feature_flags = {
        "--schema": "enable_schema",
        "--data-quality": "enable_dq",
        "--reconciliation": "enable_reconciliation",
        "--staging": "enable_staging",
    }
    for option, field in feature_flags.items():
        parser.add_argument(
            option, dest=field, action=argparse.BooleanOptionalAction, default=argparse.SUPPRESS,
            help="override the module setting for this Bronze run",
        )
    parser.add_argument(
        "--run-mode", choices=("all", "bronze_only", "silver_only"),
        default=env.get("RUN_MODE", "bronze_only"),
        help="run Bronze by default. all and silver_only include experimental Silver preparation",
    )
    parser.add_argument("--execution-group-id", default=env.get("EXECUTION_GROUP_ID"))
    parser.add_argument("--bronze-config-ids", type=config_ids, default=env.get("SOURCE_TO_BRONZE_CONFIG_IDS"))
    parser.add_argument("--silver-config-ids", type=config_ids, default=env.get("BRONZE_TO_SILVER_CONFIG_IDS"))
    parser.add_argument("--upstream-bronze-run-id", default=env.get("UPSTREAM_BRONZE_RUN_ID"))
    parser.add_argument("--staging-root", help="Spark-accessible staging directory without credentials")
    parser.add_argument("--summary", action="store_true", help="print Bronze execution keys and outcomes only")
    args = vars(parser.parse_args())
    summary = args.pop("summary")
    overrides = {field: args.pop(field) for field in feature_flags.values() if field in args}
    root = args.pop("staging_root")
    result = run_pipeline(PipelineRequest.model_validate(args), staging_root=root, **overrides)
    print(result.summary_json() if summary else result.to_json())
    if result.bronze and result.bronze.status in ("PARTIAL_FAILURE", "DEFERRED"):
        raise SystemExit(1)


if __name__ == "__main__" and "__file__" in globals():
    cli()
