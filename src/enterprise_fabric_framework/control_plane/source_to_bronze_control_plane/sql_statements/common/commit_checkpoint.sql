SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @run_id nvarchar(128) = :pipeline_run_id;
DECLARE @config_id nvarchar(128) = :source_to_bronze_config_id;
DECLARE @batch_ref nvarchar(72) = :batch_ref;
DECLARE @expected bigint, @status nvarchar(32), @requires_checkpoint bit, @committed bit;
DECLARE @cursor_schema_ref nvarchar(128), @cursor_payload nvarchar(max);

SELECT @status = status, @requires_checkpoint = requires_checkpoint, @committed = checkpoint_committed,
       @expected = checkpoint_read_version, @cursor_schema_ref = next_cursor_schema_ref,
       @cursor_payload = next_cursor_payload
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id AND batch_ref = @batch_ref;

IF @committed = 1
BEGIN
    SELECT N'COMMITTED' AS commit_status;
    RETURN;
END;
IF @status IS NULL OR @status <> N'RUNNING' OR ISNULL(@requires_checkpoint, 0) <> 1
    OR @expected IS NULL OR @cursor_schema_ref IS NULL OR @cursor_payload IS NULL
    THROW 51038, 'Checkpoint commit requires a matching running incremental batch.', 1;

IF NOT EXISTS (
    SELECT 1
    FROM control.source_to_bronze_manifest m
    JOIN control.source_to_bronze_reconciliation_result q
        ON q.pipeline_run_id = m.pipeline_run_id AND q.source_to_bronze_config_id = m.source_to_bronze_config_id
        AND q.batch_ref = m.batch_ref
    WHERE m.pipeline_run_id = @run_id AND m.source_to_bronze_config_id = @config_id
        AND m.batch_ref = @batch_ref AND m.completion_state = N'COMPLETE' AND q.passed = 1
) THROW 51037, 'Checkpoint requires complete publication and passed reconciliation for the batch.', 1;

DECLARE @current bigint;
SELECT @current = row_version
FROM control.source_to_bronze_checkpoint WITH (UPDLOCK, HOLDLOCK)
WHERE source_to_bronze_config_id = @config_id;

IF ISNULL(@current, 0) <> @expected
BEGIN
    SELECT N'VERSION_CONFLICT' AS commit_status;
    RETURN;
END;

IF @expected = 0
    INSERT control.source_to_bronze_checkpoint (
        source_to_bronze_config_id, cursor_schema_ref, cursor_payload, last_pipeline_run_id, row_version, updated_at
    ) VALUES (@config_id, @cursor_schema_ref, @cursor_payload, @run_id, 1, SYSUTCDATETIME());
ELSE
BEGIN
    UPDATE control.source_to_bronze_checkpoint
    SET cursor_schema_ref = @cursor_schema_ref, cursor_payload = @cursor_payload,
        last_pipeline_run_id = @run_id, row_version = row_version + 1, updated_at = SYSUTCDATETIME()
    WHERE source_to_bronze_config_id = @config_id AND row_version = @expected;
    IF @@ROWCOUNT <> 1
    BEGIN
        SELECT N'VERSION_CONFLICT' AS commit_status;
        RETURN;
    END;
END;

UPDATE control.source_to_bronze_run
SET checkpoint_committed = 1
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id;
SELECT N'COMMITTED' AS commit_status;
