"""Optional run-scoped Delta materialization before recording a captured batch."""

from hashlib import sha256
import logging
import re

from .contracts import PreparedBronzeExecution
from .readers.reader import DataFrame
from .stage_log import StageLog

LOGGER = logging.getLogger(__name__)


def _segment(value: str) -> str:
    if len(value) <= 128 and re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", value):
        return value
    return "~" + sha256(value.encode("utf-8")).hexdigest()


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

    path = f"{root}/{_segment(config_id)}/{_segment(run_id)}/"
    log.start("STAGING", path=path)
    try:
        spark = frame.sparkSession
        frame.write.format("delta").mode("errorifexists").option("userMetadata", batch_ref).save(path)
        # The root and both segments use a restricted alphabet. No SQL quoting characters are allowed.
        commit = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()
        if commit is None or commit.version != 0 or commit.userMetadata != batch_ref:
            raise RuntimeError("cannot verify the initial staging commit")
        staged = spark.read.format("delta").option("versionAsOf", commit.version).load(path)
    except Exception as error:
        log.fail(error, "STAGING_FAILED", path=path, verify_before_retry="true")
        raise
    log.done(path=path, staging_delta_version=commit.version)
    return staged, path, commit.version
