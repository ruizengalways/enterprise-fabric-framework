SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @expected bigint = TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.expected_row_version'));

IF NOT EXISTS (
    SELECT 1 FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
    WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
      AND status = N'RUNNING' AND read_mode IN (N'WATERMARK', N'CDC')
) THROW 51038, 'Cursor advancement requires a running incremental table.', 1;

IF NOT EXISTS (
    SELECT 1
    FROM control.source_to_bronze_run r
    JOIN control.source_to_bronze_manifest m
        ON m.pipeline_run_id = r.pipeline_run_id
        AND m.source_to_bronze_config_id = r.source_to_bronze_config_id
    JOIN control.source_to_bronze_reconciliation_result q
        ON q.pipeline_run_id = r.pipeline_run_id
        AND q.source_to_bronze_config_id = r.source_to_bronze_config_id
    WHERE r.pipeline_run_id = @pipeline_run_id AND r.source_to_bronze_config_id = @config_id
      AND m.completion_state = N'COMPLETE' AND q.passed = 1
      AND m.source_boundary_ref = JSON_VALUE(@payload_json, '$.source_boundary_ref')
      AND JSON_VALUE(r.source_boundary_json, '$.source_boundary_ref') = m.source_boundary_ref
      AND r.source_boundary_cursor_row_version = @expected
      AND (
          (r.read_mode = N'WATERMARK'
           AND JSON_VALUE(r.source_boundary_json, '$.upper_bound') =
               JSON_VALUE(@payload_json, '$.cursor_payload.watermark'))
          OR (r.read_mode = N'CDC'
              AND JSON_VALUE(@payload_json, '$.cursor_schema_ref') = N'cursor.sql_server_cdc@1'
              AND JSON_VALUE(r.source_boundary_json, '$.upper_bound') =
                  JSON_VALUE(@payload_json, '$.cursor_payload.lsn')
              AND JSON_VALUE(r.source_boundary_json, '$.source_version') =
                  JSON_VALUE(@payload_json, '$.cursor_payload.source_version'))
      )
) THROW 51037, 'Cursor requires complete publication and successful reconciliation.', 1;

DECLARE @expires_at datetime2(6);
SELECT @expires_at = lease_expires_at
FROM metadata.source_to_bronze_checkpoint WITH (UPDLOCK)
WHERE source_to_bronze_config_id = @config_id
  AND lease_owner_pipeline_run_id = @pipeline_run_id;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
UPDATE metadata.source_to_bronze_checkpoint
SET cursor_schema_ref = JSON_VALUE(@payload_json, '$.cursor_schema_ref'),
    cursor_payload = JSON_QUERY(@payload_json, '$.cursor_payload'),
    last_pipeline_run_id = @pipeline_run_id,
    row_version = row_version + 1,
    updated_at = @now,
    lease_owner_pipeline_run_id = NULL,
    lease_expires_at = NULL
WHERE source_to_bronze_config_id = @config_id
  AND lease_owner_pipeline_run_id = @pipeline_run_id
  AND @expires_at > @now
  AND row_version = @expected;
IF @@ROWCOUNT <> 1
    THROW 51012, 'Checkpoint lease or cursor version no longer matches.', 1;

UPDATE control.source_to_bronze_run
SET cursor_completed = 1
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
