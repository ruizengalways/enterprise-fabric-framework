"""Run the same task entry points serially in Docker, in isolated processes by default."""
from collections.abc import Sequence
import json
import logging
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.producer.contracts import BronzeFeatures, BronzeManifestResult, BronzeRunError

from ._cli import invoke, selection_cli
from .evaluate_quality import evaluate_quality_activity
from .finalize_group import finalize_group
from .finalize_table import finalize_table
from .prepare import prepare
from .publish_bronze import publish_bronze_activity
from .read_source import read_source
from .reconcile import reconcile_activity
from .validate_schema import validate_schema_activity


def _child(function, **params) -> dict:
    command = [sys.executable, "-m", function.__module__]
    for name, value in params.items():
        if value is None:
            continue
        if name == "features":
            for flag, enabled in (("schema", value.schema_enabled), ("data-quality", value.data_quality),
                                  ("reconciliation", value.reconciliation)):
                command.append("--" + ("" if enabled else "no-") + flag)
            command.extend(["--staging-root", value.staging_root])
        elif name == "source_to_bronze_config_ids":
            for config in value:
                command.extend(["--config-id", config])
        elif name == "source_to_bronze_config_id":
            command.extend(["--config-id", value])
        else:
            argument = value.to_json() if name in ("error", "unconfirmed_manifest") else value
            command.extend(["--" + name.replace("_", "-"), argument])

    # Keep the protocol separate from JVM stdout. A killed process cannot invent a terminal result.
    with TemporaryDirectory() as directory:
        output = Path(directory) / "output.json"
        child = subprocess.run([*command, "--output-file", str(output)], check=False)
        if not output.exists():
            raise ChildProcessError(f"{function.__name__} exited {child.returncode} without a result")
        try:
            result = json.loads(output.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ChildProcessError(f"{function.__name__} returned incomplete output") from exc
        if child.returncode and result.get("status") not in ("FAILED", "PARTIAL_FAILURE", "DEFERRED"):
            raise ChildProcessError(f"{function.__name__} exited {child.returncode}")
        return result


def run_local(*, features: BronzeFeatures, execution_group_id: str | None = None,
              source_to_bronze_config_ids: Sequence[str] | None = None, mode: str = "subprocess") -> dict:
    if mode not in ("subprocess", "in-process") or not features.staging_root:
        raise ValueError("Choose subprocess or in-process and provide a shared staging_root")
    # Do not let an empty list disappear when encoding repeated --config-id options.
    source_to_bronze_config_ids = validate_selection(execution_group_id, source_to_bronze_config_ids)
    dispatch = _child if mode == "subprocess" else invoke
    group = dispatch(
        prepare, execution_group_id=execution_group_id, source_to_bronze_config_ids=source_to_bronze_config_ids,
        features=features,
    )
    run = group["pipeline_run_id"]

    for item in group["execution_keys"]:
        config = item["source_to_bronze_config_id"]
        key = dict(pipeline_run_id=run, source_to_bronze_config_id=config)
        try:
            result = dispatch(read_source, **key)
            if "error" not in result:
                key["batch_ref"] = result["batch_ref"]
                logging.info("capture=%s", result)
                steps = (
                    (item["schema_enabled"], validate_schema_activity),
                    (item["data_quality"], evaluate_quality_activity),
                    (True, publish_bronze_activity),
                    (item["reconciliation"], reconcile_activity),
                )
                for enabled, activity in steps:
                    if enabled:
                        result = dispatch(activity, **key)
                        if "error" in result:
                            break
            error = BronzeRunError.model_validate(result["error"]) if "error" in result else None
            if "unconfirmed_manifest" in result:
                manifest = BronzeManifestResult.model_validate(result["unconfirmed_manifest"])
                dispatch(finalize_table, **key, error=error, unconfirmed_manifest=manifest)
            else:
                dispatch(finalize_table, **key, error=error)
        except Exception:
            logging.exception("Unconfirmed task run=%s config=%s. Inspect SQL before retrying.", run, config)
            # Let the group finalizer detect missing results after the remaining tables finish.
    return dispatch(finalize_group, pipeline_run_id=run)


if __name__ == "__main__":
    selection_cli(run_local, local=True)
