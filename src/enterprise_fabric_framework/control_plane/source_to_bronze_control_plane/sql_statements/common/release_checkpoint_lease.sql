SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @payload_json nvarchar(max) = :payload_json;
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');

UPDATE metadata.source_to_bronze_checkpoint
SET lease_owner_pipeline_run_id = NULL, lease_expires_at = NULL
WHERE source_to_bronze_config_id = @config_id
  AND lease_owner_pipeline_run_id = @pipeline_run_id;
