SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @payload_json nvarchar(max) = :payload_json;
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @status nvarchar(32), @read_mode nvarchar(32);

SELECT @status = status, @read_mode = read_mode
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF @status IS NULL
    THROW 51006, 'Table execution does not exist.', 1;
IF @status <> N'PREPARED'
BEGIN
    SELECT N'ALREADY_CLAIMED' AS claim_status;
    RETURN;
END;

IF @read_mode IN (N'WATERMARK', N'CDC')
BEGIN
    DECLARE @checkpoint_exists bit = 0;
    DECLARE @expires_at datetime2(6);
    SELECT @checkpoint_exists = 1, @expires_at = lease_expires_at
    FROM metadata.source_to_bronze_checkpoint WITH (UPDLOCK, HOLDLOCK)
    WHERE source_to_bronze_config_id = @config_id;

    DECLARE @now datetime2(6) = SYSUTCDATETIME();
    IF @expires_at > @now
    BEGIN
        UPDATE control.source_to_bronze_run
        SET status = N'DEFERRED'
        WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
        SELECT N'CONFLICT' AS claim_status;
        RETURN;
    END;

    IF @checkpoint_exists = 0
        INSERT metadata.source_to_bronze_checkpoint (
            source_to_bronze_config_id, row_version, updated_at
        )
        VALUES (@config_id, 0, @now);

    UPDATE metadata.source_to_bronze_checkpoint
    SET lease_owner_pipeline_run_id = @pipeline_run_id,
        lease_expires_at = DATEADD(minute, 10, @now)
    WHERE source_to_bronze_config_id = @config_id;
END;

UPDATE control.source_to_bronze_run
SET status = N'RUNNING', claimed_at = SYSUTCDATETIME()
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

IF @read_mode IN (N'WATERMARK', N'CDC')
    SELECT N'CLAIMED' AS claim_status, lease_owner_pipeline_run_id, cursor_schema_ref,
           cursor_payload AS cursor_payload_json, row_version
    FROM metadata.source_to_bronze_checkpoint
    WHERE source_to_bronze_config_id = @config_id;
ELSE
    SELECT N'CLAIMED' AS claim_status, NULL AS lease_owner_pipeline_run_id,
           NULL AS cursor_schema_ref, NULL AS cursor_payload_json, 0 AS row_version;
