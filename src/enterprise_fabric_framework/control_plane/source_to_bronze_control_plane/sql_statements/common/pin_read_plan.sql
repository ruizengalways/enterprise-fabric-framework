SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @payload nvarchar(max) = :payload_json;
DECLARE @run_id nvarchar(128) = JSON_VALUE(@payload, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload, '$.source_to_bronze_config_id');
DECLARE @batch_ref nvarchar(72) = JSON_VALUE(@payload, '$.batch_ref');
DECLARE @expected bigint = TRY_CONVERT(bigint, JSON_VALUE(@payload, '$.expected_row_version'));
DECLARE @plan nvarchar(max) = JSON_QUERY(@payload, '$.plan');
DECLARE @hash binary(32) = HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload));
DECLARE @recorded_hash binary(32), @status nvarchar(32), @requires_checkpoint bit;

SELECT @recorded_hash = read_plan_hash, @status = status, @requires_checkpoint = requires_checkpoint
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id;

IF @recorded_hash = @hash RETURN;
IF @recorded_hash IS NOT NULL THROW 51007, 'Conflicting read plan replay.', 1;
IF @status IS NULL OR @status <> N'RUNNING' OR @requires_checkpoint IS NULL
    THROW 51007, 'Read plan requires a running table execution.', 1;
IF @batch_ref IS NULL OR @plan IS NULL OR ISJSON(@plan, OBJECT) <> 1
    OR @expected IS NULL OR @expected < 0 OR (@requires_checkpoint = 0 AND @expected <> 0)
    THROW 51007, 'Invalid read plan evidence.', 1;

UPDATE control.source_to_bronze_run
SET read_plan_json = @plan, read_plan_hash = @hash, batch_ref = @batch_ref,
    checkpoint_read_version = @expected
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id;
