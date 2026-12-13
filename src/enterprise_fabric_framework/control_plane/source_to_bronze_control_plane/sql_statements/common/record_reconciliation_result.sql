SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
DECLARE @batch_ref nvarchar(4000) = JSON_VALUE(@payload_json, '$.batch_ref');

DECLARE @spec nvarchar(max), @status nvarchar(32), @capture binary(32), @recorded char(64);
SELECT @spec = execution_spec_json, @status = status, @capture = captured_batch_hash
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
  AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @pipeline_run_id)
  AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id);

IF @capture IS NULL
    THROW 51130, 'Reconciliation evidence requires a registered capture.', 1;

SELECT @recorded = payload_hash FROM control.source_to_bronze_reconciliation_result
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF @recorded = @hash RETURN;
IF @recorded IS NOT NULL
    THROW 51011, 'Conflicting reconciliation replay.', 1;
IF @status <> N'RUNNING'
    THROW 51130, 'New reconciliation evidence requires a running capture.', 1;

IF NOT EXISTS (
    SELECT 1 FROM control.source_to_bronze_manifest
    WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
        AND CONVERT(varbinary(max), batch_ref) = CONVERT(varbinary(max), @batch_ref) AND completion_state = N'COMPLETE'
) THROW 51031, 'Reconciliation does not belong to a published batch.', 1;

-- Every frozen rule must have one matching detail. The rule table key rejects duplicates.
DECLARE @priority int;
SELECT @priority = MAX(CASE
    WHEN f.rule_id IS NULL OR e.rule_id IS NULL OR f.severity <> e.severity THEN 4
    WHEN e.passed = 0 AND f.failure_action = N'FAIL' THEN 3
    WHEN e.passed = 0 THEN 2
    ELSE 1 END)
FROM OPENJSON(@spec, '$.reconciliation_rules')
    WITH (rule_id nvarchar(4000), severity nvarchar(16), failure_action nvarchar(16)) f
FULL JOIN OPENJSON(@payload_json, '$.rule_results')
    WITH (rule_id nvarchar(4000), severity nvarchar(16), passed bit) e
    ON CONVERT(varbinary(max), f.rule_id) = CONVERT(varbinary(max), e.rule_id);

IF @priority = 4 OR JSON_VALUE(@payload_json, '$.status') <>
    CASE @priority WHEN 3 THEN N'FAILED' WHEN 2 THEN N'WARNING' WHEN 1 THEN N'PASSED' END
    THROW 51133, 'Reconciliation result disagrees with frozen rules.', 1;

INSERT [control].source_to_bronze_reconciliation_result (pipeline_run_id, source_to_bronze_config_id, status, passed, batch_ref, evidence_ref, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.status'), TRY_CONVERT(bit, JSON_VALUE(@payload_json, '$.passed')), @batch_ref, JSON_VALUE(@payload_json, '$.evidence_ref'), @payload_json, @hash);
INSERT [control].source_to_bronze_reconciliation_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, passed, expected_rows, actual_rows, detail, severity) SELECT @pipeline_run_id, @config_id, rule_id, passed, expected_rows, actual_rows, detail, severity FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), passed bit, expected_rows bigint, actual_rows bigint, detail nvarchar(1024), severity nvarchar(16));
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_RECONCILIATION_RECORDED', @hash);
