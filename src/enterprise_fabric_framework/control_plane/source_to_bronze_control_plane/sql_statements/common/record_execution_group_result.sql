SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @status nvarchar(32) = JSON_VALUE(@payload_json, '$.status');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);

DECLARE @recorded_hash char(64);
SELECT @recorded_hash = result_payload_hash
FROM control.pipeline_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @run_id;
IF @@ROWCOUNT = 0
    THROW 51124, 'Pipeline run does not exist.', 1;

IF @recorded_hash IS NOT NULL
BEGIN
    IF @recorded_hash <> @hash
        THROW 51014, 'Conflicting execution-group replay.', 1;
    RETURN;
END;

UPDATE control.pipeline_run
SET status = @status,
    result_json = @payload_json,
    result_payload_hash = @hash,
    completed_at = CASE WHEN @status = N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END
WHERE pipeline_run_id = @run_id;
