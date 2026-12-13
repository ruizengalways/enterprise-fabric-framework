"""B4. Publish only the captured version approved by every enabled check."""
from enterprise_fabric_framework.producer.runtime import prepare_publication, publish_bronze
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver, SparkDeltaCommitEvidenceResolver
from enterprise_fabric_framework.quality import QualityEvaluation

from ._cli import ManifestRecordError, activity_cli
from ._runtime import control_plane, staged_frame


def publish_bronze_activity(pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str) -> dict:
    manager = control_plane()
    execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
    spec = execution.execution_spec
    if spec.features.schema_enabled:
        schema = manager.load_schema_result(execution, batch_ref=batch_ref, running=True)
        if schema is None or not schema.passed:
            raise RuntimeError("Schema has not passed")
    quality = None
    if spec.features.data_quality:
        quality = manager.load_quality_result(execution, batch_ref=batch_ref, running=True)
        if quality is None or quality.overall_status not in ("PASSED", "WARNING"):
            raise RuntimeError("Quality has not passed")
        # REPORT and successful FAIL rules preserve every row of the original version.
        if quality.evaluated_rows is None or quality.accepted_rows != quality.evaluated_rows or quality.quarantined_rows:
            raise RuntimeError("Filtered data requires a separately approved Delta version")

    manifest = manager.load_bronze_manifest(execution, batch_ref=batch_ref, running=True)
    if manifest is None:
        frame = staged_frame(manager, execution, batch_ref)
        publication = prepare_publication(
            frame, source_row_count=None, quality=QualityEvaluation(frame, None, quality) if quality else None,
        )
        writer = DefaultBronzeWriterResolver().resolve(spec.bronze_writer)
        writer.validate_target(spec.bronze_target)
        manifest = publish_bronze(
            execution, publication, batch_ref=batch_ref, writer=writer,
            user_metadata=manager.build_commit_metadata(execution, batch_ref=batch_ref),
            commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
        )
        try:
            manager.record_bronze_manifest_result(execution, manifest)
        except Exception as error:
            raise ManifestRecordError(manifest) from error
    if manifest.completion_state != "COMPLETE":
        raise RuntimeError("Incomplete publication requires inspection")
    return dict(status=manifest.completion_state, published_rows=manifest.published_rows)


if __name__ == "__main__":
    activity_cli(publish_bronze_activity)
