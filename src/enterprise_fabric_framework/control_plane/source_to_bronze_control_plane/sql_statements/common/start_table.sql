SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @pipeline_run_id nvarchar(max) = :pipeline_run_id;
DECLARE @config_id nvarchar(max) = :source_to_bronze_config_id;
DECLARE @requires_checkpoint bit = :requires_checkpoint;

UPDATE control.source_to_bronze_run
SET status = N'RUNNING', requires_checkpoint = @requires_checkpoint, claimed_at = SYSUTCDATETIME()
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
    AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @pipeline_run_id)
    AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id)
    AND status = N'PREPARED'
    AND ((read_mode = N'INCREMENTAL' AND @requires_checkpoint = 1)
      OR (read_mode = N'FULL' AND @requires_checkpoint = 0));

IF @@ROWCOUNT = 1
    SELECT N'STARTED' AS start_status;
ELSE
BEGIN
    DECLARE @status nvarchar(32);
    SELECT @status = status FROM control.source_to_bronze_run
    WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
        AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @pipeline_run_id)
        AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id);
    IF @status IS NULL
        THROW 51006, 'Table execution does not exist.', 1;
    IF @status = N'PREPARED'
        THROW 51127, 'Checkpoint requirement disagrees with the frozen read mode.', 1;
    SELECT N'ALREADY_STARTED' AS start_status;
END;
