SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @pipeline_run_id nvarchar(128) = :pipeline_run_id;
DECLARE @config_id nvarchar(128) = :source_to_bronze_config_id;
DECLARE @requires_checkpoint bit = :requires_checkpoint;
DECLARE @status nvarchar(32);

SELECT @status = status
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

IF @status IS NULL
    THROW 51006, 'Table execution does not exist.', 1;
IF @status <> N'PREPARED'
BEGIN
    SELECT N'ALREADY_CLAIMED' AS claim_status;
    RETURN;
END;

UPDATE control.source_to_bronze_run
SET status = N'RUNNING', requires_checkpoint = @requires_checkpoint, claimed_at = SYSUTCDATETIME()
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

SELECT N'CLAIMED' AS claim_status;
