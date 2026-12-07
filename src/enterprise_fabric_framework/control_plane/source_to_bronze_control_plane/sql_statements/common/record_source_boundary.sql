SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @boundary nvarchar(max) = JSON_QUERY(@payload_json, '$.boundary');
DECLARE @cursor_version bigint = TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.cursor_row_version'));
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
UPDATE [control].source_to_bronze_run SET source_boundary_json = @boundary, source_boundary_payload_hash = @hash, source_boundary_cursor_row_version = @cursor_version WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND source_boundary_payload_hash IS NULL;
IF NOT EXISTS (SELECT 1 FROM [control].source_to_bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) THROW 51007, 'Table execution does not exist.', 1;
SELECT source_boundary_json, source_boundary_cursor_row_version FROM [control].source_to_bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
