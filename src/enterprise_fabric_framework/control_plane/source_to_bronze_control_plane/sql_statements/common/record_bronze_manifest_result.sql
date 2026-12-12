SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);

IF NOT EXISTS (
    SELECT 1 FROM control.source_to_bronze_run
    WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
        AND captured_batch_hash IS NOT NULL AND batch_ref = JSON_VALUE(@payload_json, '$.batch_ref')
        AND bronze_target = JSON_VALUE(@payload_json, '$.bronze_target')
) THROW 51031, 'Manifest does not belong to the captured batch.', 1;

DECLARE @recorded_hash char(64);
SELECT @recorded_hash = payload_hash
FROM control.source_to_bronze_manifest WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

IF @recorded_hash IS NOT NULL
BEGIN
    IF @recorded_hash <> @hash
        THROW 51010, 'Conflicting manifest replay.', 1;
    RETURN;
END;

INSERT control.source_to_bronze_manifest (
    pipeline_run_id, source_to_bronze_config_id, bronze_target, completion_state, batch_ref,
    delta_version, selected_rows, published_rows, rejected_rows,
    target_commit_ref, evidence_ref, result_json, payload_hash
) VALUES (
    @pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.bronze_target'),
    JSON_VALUE(@payload_json, '$.completion_state'), JSON_VALUE(@payload_json, '$.batch_ref'),
    TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.delta_version')),
    TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.selected_rows')),
    TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.published_rows')),
    TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.rejected_rows')),
    JSON_VALUE(@payload_json, '$.target_commit_ref'), JSON_VALUE(@payload_json, '$.evidence_ref'),
    @payload_json, @hash
);

INSERT control.source_to_bronze_audit_event (
    pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash
) VALUES (@pipeline_run_id, @config_id, N'BRONZE_MANIFEST_RECORDED', @hash);
