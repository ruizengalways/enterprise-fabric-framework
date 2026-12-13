SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);

DECLARE @spec nvarchar(max), @status nvarchar(32), @capture binary(32), @recorded char(64);
SELECT @spec = execution_spec_json, @status = status, @capture = captured_batch_hash
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
  AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @pipeline_run_id)
  AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id);

IF @capture IS NULL
    THROW 51130, 'Schema evidence requires a registered capture.', 1;

SELECT @recorded = payload_hash FROM control.source_to_bronze_schema_result
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF @recorded = @hash RETURN;
IF @recorded IS NOT NULL
    THROW 51105, 'Conflicting schema-result replay.', 1;
IF @status <> N'RUNNING'
    THROW 51130, 'New schema evidence requires a running capture.', 1;

DECLARE @schema_ref nvarchar(4000) = JSON_VALUE(@spec, '$.schema_policy.schema_ref');
IF JSON_VALUE(@spec, '$.features.schema_enabled') = N'false' OR @schema_ref IS NULL
    OR CONVERT(varbinary(max), @schema_ref) <> CONVERT(varbinary(max), JSON_VALUE(@payload_json, '$.schema_ref'))
    THROW 51131, 'Schema evidence must match the frozen schema policy.', 1;

INSERT [control].source_to_bronze_schema_result (pipeline_run_id, source_to_bronze_config_id, schema_ref, status, actual_columns_json, detail, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.schema_ref'), JSON_VALUE(@payload_json, '$.status'), JSON_QUERY(@payload_json, '$.actual_columns'), JSON_VALUE(@payload_json, '$.detail'), @payload_json, @hash);
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_SCHEMA_RECORDED', @hash);
