SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @status nvarchar(32) = JSON_VALUE(@payload_json, '$.status');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
DECLARE @previous_source_json nvarchar(max) = REPLACE(@payload_json, N'"source_ref":', N'"source_object_ref":');
DECLARE @previous_source_hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256',
    CONVERT(varbinary(max), @previous_source_json)), 2);
DECLARE @previous_target_hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256',
    CONVERT(varbinary(max), REPLACE(@payload_json, N'"bronze_target":', N'"bronze_relation_ref":'))), 2);
DECLARE @previous_both_hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256',
    CONVERT(varbinary(max), REPLACE(@previous_source_json, N'"bronze_target":', N'"bronze_relation_ref":'))), 2);

DECLARE @recorded_hash char(64);
SELECT @recorded_hash = result_payload_hash
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF @@ROWCOUNT = 0
    THROW 51006, 'Table execution does not exist.', 1;

IF @recorded_hash IS NOT NULL
BEGIN
    IF @recorded_hash NOT IN (@hash, @previous_source_hash, @previous_target_hash, @previous_both_hash)
        THROW 51013, 'Conflicting terminal-result replay.', 1;
    RETURN;
END;

IF @status IN (N'SUCCEEDED', N'SUCCEEDED_WITH_WARNINGS') AND NOT EXISTS (
    SELECT 1
    FROM control.source_to_bronze_run r
    JOIN control.source_to_bronze_manifest m
        ON m.pipeline_run_id = r.pipeline_run_id
        AND m.source_to_bronze_config_id = r.source_to_bronze_config_id
    JOIN control.source_to_bronze_reconciliation_result q
        ON q.pipeline_run_id = r.pipeline_run_id
        AND q.source_to_bronze_config_id = r.source_to_bronze_config_id
        AND q.batch_ref = m.batch_ref
    WHERE r.pipeline_run_id = @pipeline_run_id
        AND r.source_to_bronze_config_id = @config_id
        AND m.completion_state = N'COMPLETE'
        AND q.passed = 1
        AND r.status = N'RUNNING' AND r.batch_ref = m.batch_ref
      AND (r.requires_checkpoint = 0 OR r.checkpoint_committed = 1)
) THROW 51039, 'Successful table execution requires publication, reconciliation, and valid capture-mode completion.', 1;

UPDATE control.source_to_bronze_run
SET status = @status,
    result_json = @payload_json,
    result_payload_hash = @hash,
    completed_at = CASE WHEN @status = N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

INSERT control.source_to_bronze_audit_event (
    pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash
)
VALUES (@pipeline_run_id, @config_id, N'BRONZE_RUN_TERMINAL', @hash);
