SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @group_id nvarchar(128) = JSON_VALUE(@payload_json, '$.execution_group_id');

INSERT control.pipeline_run (
    pipeline_run_id, execution_group_id, status,
    orchestrator, orchestrator_run_id, orchestrator_step_run_id
)
VALUES (
    @pipeline_run_id, @group_id, N'PREPARED',
    JSON_VALUE(@payload_json, '$.orchestrator'),
    JSON_VALUE(@payload_json, '$.orchestrator_run_id'),
    JSON_VALUE(@payload_json, '$.orchestrator_step_run_id')
);
INSERT control.source_to_bronze_run (
    pipeline_run_id, source_to_bronze_config_id, source_ref, source_reader,
    bronze_target, read_mode, execution_spec_json, status
)
OUTPUT inserted.source_to_bronze_config_id
SELECT @pipeline_run_id, source_to_bronze_config_id, source_ref, source_reader,
       bronze_target, read_mode, execution_spec_json, N'PREPARED'
FROM OPENJSON(@payload_json, '$.executions') WITH (
    source_to_bronze_config_id nvarchar(128),
    source_ref nvarchar(512) '$.execution_spec.source_ref',
    source_reader nvarchar(128) '$.execution_spec.source_reader',
    bronze_target nvarchar(512) '$.execution_spec.bronze_target',
    read_mode nvarchar(32) '$.execution_spec.read_mode',
    execution_spec_json nvarchar(max) '$.execution_spec' AS JSON
);
