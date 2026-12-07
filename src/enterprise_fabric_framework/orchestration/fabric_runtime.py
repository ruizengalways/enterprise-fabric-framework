"""Resolve external invocation lineage from Fabric runtime or local development."""

from uuid import uuid4


def resolve_fabric_activity_ids(
    mode: str,
    *,
    pipeline_run_id: str | None = None,
    operation_id: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the external Pipeline and operation IDs for one invocation."""
    if mode in ("DEV_FABRIC_SQL", "DEV_LOCAL_SQL"):
        return f"dev-pipeline-{uuid4().hex}", f"dev-operation-{uuid4().hex}"
    if pipeline_run_id is not None and operation_id is not None:
        return pipeline_run_id, operation_id

    from notebookutils import runtime

    context = runtime.context
    return (
        pipeline_run_id or context.get("pipelineRunId"),
        operation_id or context.get("activityId") or context.get("currentRunId"),
    )
