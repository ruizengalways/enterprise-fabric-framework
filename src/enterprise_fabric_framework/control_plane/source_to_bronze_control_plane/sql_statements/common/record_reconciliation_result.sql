SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
DECLARE @batch_ref nvarchar(4000) = JSON_VALUE(@payload_json, '$.batch_ref');
IF NOT EXISTS (
    SELECT 1 FROM control.source_to_bronze_manifest
    WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
        AND CONVERT(varbinary(max), batch_ref) = CONVERT(varbinary(max), @batch_ref) AND completion_state = N'COMPLETE'
) THROW 51031, 'Reconciliation does not belong to a published batch.', 1;
IF EXISTS (SELECT 1 FROM [control].source_to_bronze_reconciliation_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51011, 'Conflicting reconciliation replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [control].source_to_bronze_reconciliation_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [control].source_to_bronze_reconciliation_result (pipeline_run_id, source_to_bronze_config_id, status, passed, batch_ref, evidence_ref, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.status'), TRY_CONVERT(bit, JSON_VALUE(@payload_json, '$.passed')), @batch_ref, JSON_VALUE(@payload_json, '$.evidence_ref'), @payload_json, @hash);
INSERT [control].source_to_bronze_reconciliation_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, passed, expected_rows, actual_rows, detail, severity) SELECT @pipeline_run_id, @config_id, rule_id, passed, expected_rows, actual_rows, detail, severity FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), passed bit, expected_rows bigint, actual_rows bigint, detail nvarchar(1024), severity nvarchar(16));
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_RECONCILIATION_RECORDED', @hash); END;
