SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF NOT EXISTS (SELECT 1 FROM [control].source_to_bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) THROW 51104, 'Schema evidence table execution does not exist.', 1;
IF EXISTS (SELECT 1 FROM [control].source_to_bronze_schema_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51105, 'Conflicting schema-result replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [control].source_to_bronze_schema_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [control].source_to_bronze_schema_result (pipeline_run_id, source_to_bronze_config_id, schema_ref, status, actual_columns_json, detail, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.schema_ref'), JSON_VALUE(@payload_json, '$.status'), JSON_QUERY(@payload_json, '$.actual_columns'), JSON_VALUE(@payload_json, '$.detail'), @payload_json, @hash);
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_SCHEMA_RECORDED', @hash); END;
