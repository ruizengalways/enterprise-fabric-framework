SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @payload_json nvarchar(max) = :payload_json;
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @expires_at datetime2(6);

SELECT @expires_at = lease_expires_at
FROM metadata.source_to_bronze_checkpoint WITH (UPDLOCK)
WHERE source_to_bronze_config_id = @config_id
  AND lease_owner_pipeline_run_id = @pipeline_run_id;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
UPDATE metadata.source_to_bronze_checkpoint
SET lease_expires_at = DATEADD(minute, 10, @now)
OUTPUT inserted.source_to_bronze_config_id
WHERE source_to_bronze_config_id = @config_id
  AND lease_owner_pipeline_run_id = @pipeline_run_id
  AND @expires_at > @now;
