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
    THROW 51130, 'Quality evidence requires a registered capture.', 1;

SELECT @recorded = payload_hash FROM control.source_to_bronze_quality_result
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF @recorded = @hash RETURN;
IF @recorded IS NOT NULL
    THROW 51008, 'Conflicting quality-result replay.', 1;
IF @status <> N'RUNNING'
    THROW 51130, 'New quality evidence requires a running capture.', 1;

IF JSON_VALUE(@spec, '$.features.data_quality') = N'false'
    THROW 51132, 'Quality checks are disabled.', 1;

-- Every frozen rule must have one matching detail. The rule table key rejects duplicates.
DECLARE @priority int;
SELECT @priority = MAX(CASE
    WHEN f.rule_id IS NULL OR e.rule_id IS NULL OR f.severity <> e.severity THEN 4
    WHEN (e.failed_rows = 0 AND e.status <> N'PASSED') OR (e.failed_rows > 0 AND e.status = N'PASSED') THEN 4
    WHEN e.passed_rows + e.failed_rows <> TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.evaluated_rows')) THEN 4
    WHEN e.failed_rows > 0 AND f.failure_action = N'FAIL' THEN 3
    WHEN e.failed_rows > 0 THEN 2
    ELSE 1 END)
FROM OPENJSON(@spec, '$.quality_rules')
    WITH (rule_id nvarchar(4000), severity nvarchar(16), failure_action nvarchar(16)) f
FULL JOIN OPENJSON(@payload_json, '$.rule_results')
    WITH (rule_id nvarchar(4000), severity nvarchar(16), status nvarchar(32), passed_rows bigint, failed_rows bigint) e
    ON CONVERT(varbinary(max), f.rule_id) = CONVERT(varbinary(max), e.rule_id);

IF @priority = 4 OR JSON_VALUE(@payload_json, '$.overall_status') <>
    CASE @priority WHEN 3 THEN N'FAILED' WHEN 2 THEN N'WARNING' WHEN 1 THEN N'PASSED' END
    THROW 51133, 'Quality result disagrees with frozen rules.', 1;

INSERT [control].source_to_bronze_quality_result (pipeline_run_id, source_to_bronze_config_id, overall_status, evaluated_rows, accepted_rows, quarantined_rows, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.overall_status'), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.evaluated_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.accepted_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.quarantined_rows')), @payload_json, @hash);
INSERT [control].source_to_bronze_quality_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref) SELECT @pipeline_run_id, @config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), status nvarchar(32), passed_rows bigint, failed_rows bigint, severity nvarchar(16), evidence_ref nvarchar(1024));
INSERT [control].source_to_bronze_quality_violation_ref (pipeline_run_id, source_to_bronze_config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref) SELECT @pipeline_run_id, @config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref FROM OPENJSON(@payload_json, '$.violations') WITH (violation_id nvarchar(128), rule_id nvarchar(128), violation_code nvarchar(128), record_identity_ref nvarchar(1024), evidence_ref nvarchar(1024));
INSERT [control].source_to_bronze_audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_QUALITY_RECORDED', @hash);
