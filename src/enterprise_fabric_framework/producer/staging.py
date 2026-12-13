"""Optional run-scoped Delta materialization before recording a captured batch."""

from hashlib import sha256
import logging
import re
from typing import Any

from .contracts import PreparedBronzeExecution
from .readers.reader import DataFrame
from .stage_log import StageLog

LOGGER = logging.getLogger(__name__)


def _segment(value: str) -> str:
    if len(value) <= 128 and re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", value):
        return value
    return "~" + sha256(value.encode("utf-8")).hexdigest()


def staging_suffix(pipeline_run_id: str, source_to_bronze_config_id: str) -> str:
    """Return the exact root-relative suffix used by the writer and capture SQL."""
    return f"/{_segment(source_to_bronze_config_id)}/{_segment(pipeline_run_id)}/"


def validate_staging_evidence(
    execution: PreparedBronzeExecution, path: object, version: object,
) -> tuple[str, int]:
    root = execution.execution_spec.features.staging_root
    if root is None:
        raise ValueError("staging is disabled for this execution")
    expected = root + staging_suffix(execution.pipeline_run_id, execution.source_to_bronze_config_id)
    if path != expected or type(version) is not int or version != 0:
        raise ValueError("Staging evidence does not match the frozen configuration")
    return expected, version


def read_staged_batch(
    spark: Any, execution: PreparedBronzeExecution, *, batch_ref: str,
    staging_path: str, staging_delta_version: int,
) -> DataFrame:
    """Reopen the verified capture even if later versions have been written."""
    path, version = validate_staging_evidence(execution, staging_path, staging_delta_version)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    commit = history.where(f"version = {version}").first()
    return _read_verified(spark, path, batch_ref, commit)


def _read_verified(spark: Any, path: str, batch_ref: str, commit: Any) -> DataFrame:
    if commit is None or commit.version != 0 or commit.userMetadata != batch_ref:
        raise RuntimeError("cannot verify the initial staging commit")
    return spark.read.format("delta").option("versionAsOf", commit.version).load(path)


def stage_batch(
    execution: PreparedBronzeExecution, batch_ref: str, frame: DataFrame,
) -> tuple[DataFrame, str | None, int | None]:
    """Write a new Delta table once and return a read pinned to its verified commit."""
    root = execution.execution_spec.features.staging_root
    run_id = execution.pipeline_run_id
    config_id = execution.source_to_bronze_config_id
    log = StageLog(LOGGER, run_id, config_id)
    log.batch_ref = batch_ref
    if root is None:
        log.skip("STAGING", "enable_staging_false")
        return frame, None, None

    path = root + staging_suffix(run_id, config_id)
    log.start("STAGING", path=path)
    try:
        spark = frame.sparkSession
        frame.write.format("delta").mode("errorifexists").option("userMetadata", batch_ref).save(path)
        # The root and both segments use a restricted alphabet. No SQL quoting characters are allowed.
        commit = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()
        staged = _read_verified(spark, path, batch_ref, commit)
    except Exception as error:
        log.fail(error, "STAGING_FAILED", path=path, verify_before_retry="true")
        raise
    log.done(path=path, staging_delta_version=commit.version)
    return staged, path, commit.version
