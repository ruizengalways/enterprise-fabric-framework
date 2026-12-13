SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @pipeline_run_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(4000) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @status nvarchar(32) = JSON_VALUE(@payload_json, '$.status');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);

DECLARE @committed bit;
DECLARE @recorded_hash char(64), @current_status nvarchar(32);
SELECT @committed = checkpoint_committed, @recorded_hash = result_payload_hash, @current_status = status
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id
    AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @pipeline_run_id)
    AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id);
IF @@ROWCOUNT = 0
    THROW 51006, 'Table execution does not exist.', 1;

IF @recorded_hash IS NOT NULL
BEGIN
    IF @recorded_hash <> @hash
        THROW 51013, 'Conflicting terminal-result replay.', 1;
    RETURN;
END;

IF @committed = 1 AND @status IN (N'FAILED', N'DEFERRED')
    THROW 51134, 'Cannot fail a table after its checkpoint was committed.', 1;

-- A duplicate launcher may fail preflight before it reaches start_table.
IF @current_status = N'RUNNING' AND (
    @status = N'DEFERRED' OR JSON_VALUE(@payload_json, '$.error.stage') IN (N'VALIDATE_CAPABILITIES', N'START_TABLE')
)
    THROW 51128, 'Table already started. Cannot replace it with a pre-start result.', 1;

IF @status IN (N'SUCCEEDED', N'SUCCEEDED_WITH_WARNINGS') AND NOT EXISTS (
    SELECT 1
    FROM control.source_to_bronze_run r
    JOIN control.source_to_bronze_manifest m
        ON m.pipeline_run_id = r.pipeline_run_id
        AND m.source_to_bronze_config_id = r.source_to_bronze_config_id
    JOIN control.source_to_bronze_reconciliation_result q
        ON q.pipeline_run_id = r.pipeline_run_id
        AND q.source_to_bronze_config_id = r.source_to_bronze_config_id
        AND q.batch_ref = m.batch_ref
    LEFT JOIN control.source_to_bronze_schema_result s
        ON s.pipeline_run_id = r.pipeline_run_id AND s.source_to_bronze_config_id = r.source_to_bronze_config_id
    LEFT JOIN control.source_to_bronze_quality_result d
        ON d.pipeline_run_id = r.pipeline_run_id AND d.source_to_bronze_config_id = r.source_to_bronze_config_id
    WHERE r.pipeline_run_id = @pipeline_run_id
        AND r.source_to_bronze_config_id = @config_id
        AND m.completion_state = N'COMPLETE'
        AND q.passed = 1
        AND r.status = N'RUNNING' AND r.batch_ref = m.batch_ref
        AND @status = CASE WHEN q.status = N'WARNING' OR d.overall_status = N'WARNING'
            THEN N'SUCCEEDED_WITH_WARNINGS' ELSE N'SUCCEEDED' END
        AND CONVERT(varbinary(max), JSON_VALUE(@payload_json, '$.source_read.pipeline_run_id'))
            = CONVERT(varbinary(max), @pipeline_run_id)
        AND CONVERT(varbinary(max), JSON_VALUE(@payload_json, '$.source_read.source_to_bronze_config_id'))
            = CONVERT(varbinary(max), @config_id)
        AND CONVERT(varbinary(max), JSON_VALUE(@payload_json, '$.source_read.batch_ref')) = CONVERT(varbinary(max), r.batch_ref)
        AND CONVERT(varbinary(max), JSON_VALUE(@payload_json, '$.source_read.source_ref')) = CONVERT(varbinary(max), r.source_ref)
        AND JSON_VALUE(@payload_json, '$.source_read.read_mode') = r.read_mode
        AND ((r.read_mode = N'FULL' AND r.requires_checkpoint = 0)
          OR (r.read_mode = N'INCREMENTAL' AND r.requires_checkpoint = 1 AND r.checkpoint_committed = 1))
        AND CONVERT(varbinary(max), JSON_QUERY(@payload_json, '$.manifest')) = CONVERT(varbinary(max), m.result_json)
        AND CONVERT(varbinary(max), JSON_QUERY(@payload_json, '$.reconciliation'))
            = CONVERT(varbinary(max), JSON_MODIFY(q.result_json, '$.batch_ref', NULL))
        AND ((COALESCE(JSON_VALUE(r.execution_spec_json, '$.features.reconciliation'), N'true') = N'true'
              AND q.status IN (N'PASSED', N'WARNING'))
          OR (JSON_VALUE(r.execution_spec_json, '$.features.reconciliation') = N'false' AND q.status = N'SKIPPED'))
        AND (COALESCE(JSON_VALUE(r.execution_spec_json, '$.features.schema_enabled'), N'true') = N'false'
          OR (s.status = N'PASSED'
              AND CONVERT(varbinary(max), s.schema_ref)
                  = CONVERT(varbinary(max), JSON_VALUE(r.execution_spec_json, '$.schema_policy.schema_ref'))
              AND CONVERT(varbinary(max), JSON_QUERY(@payload_json, '$.schema_validation'))
              = CONVERT(varbinary(max), s.result_json)))
        AND (COALESCE(JSON_VALUE(r.execution_spec_json, '$.features.data_quality'), N'true') = N'false'
          OR (d.overall_status IN (N'PASSED', N'WARNING') AND CONVERT(varbinary(max), JSON_QUERY(@payload_json, '$.quality'))
              = CONVERT(varbinary(max), d.result_json)))
) THROW 51039, 'Successful table execution requires publication, reconciliation, and valid capture-mode completion.', 1;

UPDATE control.source_to_bronze_run
SET status = @status,
    result_json = @payload_json,
    result_payload_hash = @hash,
    completed_at = CASE WHEN @status = N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END
WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;

INSERT control.source_to_bronze_audit_event (
    pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash
)
VALUES (@pipeline_run_id, @config_id, N'BRONZE_RUN_TERMINAL', @hash);
