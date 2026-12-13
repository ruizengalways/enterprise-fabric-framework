"""C. Collect all expected terminal results. Missing children prevent group completion."""
from enterprise_fabric_framework.orchestration.bronze import finalize_bronze_group

from ._cli import activity_cli
from ._runtime import control_plane


def finalize_group(pipeline_run_id: str) -> dict:
    outcome = finalize_bronze_group(control_plane(), pipeline_run_id)
    return dict(pipeline_run_id=pipeline_run_id, status=outcome.status, tables=[
        dict(source_to_bronze_config_id=r.source_to_bronze_config_id, status=r.status) for r in outcome.run_results
    ])


if __name__ == "__main__":
    activity_cli(finalize_group)
