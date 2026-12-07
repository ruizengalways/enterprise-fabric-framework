SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF EXISTS (SELECT 1 FROM [control].source_to_bronze_quality_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51008, 'Conflicting quality-result replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [control].source_to_bronze_quality_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [control].source_to_bronze_quality_result (pipeline_run_id, source_to_bronze_config_id, overall_status, evaluated_rows, accepted_rows, quarantined_rows, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.overall_status'), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.evaluated_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.accepted_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.quarantined_rows')), @payload_json, @hash);
INSERT [control].source_to_bronze_quality_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref) SELECT @pipeline_run_id, @config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), status nvarchar(32), passed_rows bigint, failed_rows bigint, severity nvarchar(16), evidence_ref nvarchar(1024));
INSERT [control].source_to_bronze_quality_violation_ref (pipeline_run_id, source_to_bronze_config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref) SELECT @pipeline_run_id, @config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref FROM OPENJSON(@payload_json, '$.violations') WITH (violation_id nvarchar(128), rule_id nvarchar(128), violation_code nvarchar(128), record_identity_ref nvarchar(1024), evidence_ref nvarchar(1024));
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_QUALITY_RECORDED', @hash); END;
