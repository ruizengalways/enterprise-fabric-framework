"""CLI transport for the example tasks. Only bounded routing data goes to the parent."""
import argparse
import json
import logging
import os
from pathlib import Path

from enterprise_fabric_framework.control_plane import BronzeTableAlreadyStartedError
from enterprise_fabric_framework.orchestration.bronze import describe_bronze_failure
from enterprise_fabric_framework.orchestration.postgresql import bronze_features
from enterprise_fabric_framework.producer.contracts import BronzeManifestResult, BronzeRunError
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError
from enterprise_fabric_framework.producer.stage_log import StageLog
from enterprise_fabric_framework.utils.environment import load_environment, read_env_bool, read_env_json_array


class ManifestRecordError(ProducerRuntimeError):
    """The append completed. Carry its bounded evidence across the failure route."""

    def __init__(self, manifest: BronzeManifestResult):
        super().__init__("RECORD_MANIFEST_FAILED", "RECORD_MANIFEST", retryable=False)
        self.manifest = manifest


def parser_for_task() -> argparse.ArgumentParser:
    load_environment(os.getenv("EFB_ENV_FILE"))
    logging.basicConfig(level=logging.INFO if read_env_bool(os.environ, "VERBOSE", default=True) else logging.WARNING)
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-file", type=Path)
    return parser


def emit(result: dict, path: Path | None) -> None:
    payload = json.dumps(result)
    if path:
        path.write_text(payload, encoding="utf-8")
    else:
        print(payload)
    if result.get("status") in ("FAILED", "PARTIAL_FAILURE", "DEFERRED"):
        raise SystemExit(1)


def selection_cli(function, *, local: bool = False) -> None:
    parser = parser_for_task()
    parser.add_argument("--execution-group-id")
    parser.add_argument("--config-id", action="append")
    parser.add_argument("--staging-root")
    for name in ("schema", "data-quality", "reconciliation", "staging"):
        parser.add_argument("--" + name, action=argparse.BooleanOptionalAction)
    if local:
        parser.add_argument("--mode", choices=("in-process", "subprocess"), default="subprocess")
    args = parser.parse_args()
    group, ids = args.execution_group_id, args.config_id
    if group is None and ids is None:
        group = os.getenv("EXECUTION_GROUP_ID")
        ids = read_env_json_array(os.environ, "SOURCE_TO_BRONZE_CONFIG_IDS")
    staging = True if args.staging_root and args.staging is None else args.staging
    features = bronze_features(
        os.environ, enable_schema=args.schema, enable_dq=args.data_quality, enable_reconciliation=args.reconciliation,
        enable_staging=staging, staging_root=args.staging_root,
    )
    result = function(execution_group_id=group, source_to_bronze_config_ids=ids, features=features,
                      **({"mode": args.mode} if local else {}))
    emit(result, args.output_file)


def invoke(function, **kwargs) -> dict:
    """Return bounded diagnostics for ordinary stage failures. Never claim a duplicate launch."""
    if "pipeline_run_id" not in kwargs:
        return function(**kwargs)
    name = function.__name__.removesuffix("_activity").upper()
    log = StageLog(logging.getLogger(function.__module__), kwargs["pipeline_run_id"],
                   kwargs.get("source_to_bronze_config_id", "-"))
    log.batch_ref = kwargs.get("batch_ref")
    log.start(name)
    try:
        result = function(**kwargs)
        log.done(outcome=result.get("status"))
        return result
    except BronzeTableAlreadyStartedError:
        raise
    except Exception as exc:
        diagnostic = describe_bronze_failure(name, exc)
        log.fail(exc, diagnostic.code, stage=diagnostic.stage)
        if name in ("FINALIZE_TABLE", "FINALIZE_GROUP"):
            raise
        failure = {"status": "FAILED", "error": diagnostic.model_dump(mode="json")}
        if isinstance(exc, ManifestRecordError):
            failure["unconfirmed_manifest"] = exc.manifest.model_dump(mode="json")
        return failure


def activity_cli(function) -> None:
    parser = parser_for_task()
    parser.add_argument("--pipeline-run-id", required=True)
    if function.__name__ != "finalize_group":
        parser.add_argument("--config-id", dest="source_to_bronze_config_id", required=True)
        if function.__name__ != "read_source":
            parser.add_argument("--batch-ref", required=function.__name__ != "finalize_table")
        if function.__name__ == "finalize_table":
            parser.add_argument("--error", type=BronzeRunError.from_json)
            parser.add_argument("--unconfirmed-manifest", type=BronzeManifestResult.from_json)
    params = vars(parser.parse_args())
    output = params.pop("output_file")
    emit(invoke(function, **params), output)
