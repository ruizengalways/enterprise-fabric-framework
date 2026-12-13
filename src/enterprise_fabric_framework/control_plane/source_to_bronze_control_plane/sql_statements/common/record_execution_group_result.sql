SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @payload_json nvarchar(max) = :payload_json;

DECLARE @run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @status nvarchar(32) = JSON_VALUE(@payload_json, '$.status');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);

DECLARE @recorded_hash char(64);
SELECT @recorded_hash = result_payload_hash
FROM control.pipeline_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @run_id;
IF @@ROWCOUNT = 0
    THROW 51124, 'Pipeline run does not exist.', 1;

IF @recorded_hash IS NOT NULL
BEGIN
    IF @recorded_hash <> @hash
        THROW 51014, 'Conflicting execution-group replay.', 1;
    RETURN;
END;

-- Validate the first write against every prepared row, including unfinished tables.
DECLARE @problem nvarchar(4000), @priority int, @message nvarchar(2048);
WITH submitted AS (
    SELECT JSON_VALUE([value], '$.source_to_bronze_config_id') AS config_id,
           JSON_VALUE([value], '$.pipeline_run_id') AS run_id,
           JSON_VALUE([value], '$.status') AS status,
           [value] AS result_json,
           COUNT(*) OVER (PARTITION BY JSON_VALUE([value], '$.source_to_bronze_config_id')) AS copies
    FROM OPENJSON(@payload_json, '$.run_results')
), prepared AS (
    SELECT source_to_bronze_config_id AS config_id, status, result_json, result_payload_hash
    FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
    WHERE pipeline_run_id = @run_id
)
SELECT @problem = MAX(CASE WHEN
           p.config_id IS NULL OR s.config_id IS NULL OR s.copies <> 1
           OR s.run_id IS NULL OR s.run_id <> @run_id
           OR s.status IS NULL OR s.status <> p.status
           OR p.status NOT IN (N'FAILED', N'DEFERRED', N'SUCCEEDED_WITH_WARNINGS', N'SUCCEEDED')
           OR p.result_json IS NULL OR p.result_payload_hash IS NULL
           OR CONVERT(varbinary(max), s.result_json) <> CONVERT(varbinary(max), p.result_json)
           OR CONVERT(char(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), s.result_json)), 2)
              <> p.result_payload_hash
       THEN COALESCE(p.config_id, NULLIF(s.config_id, N''), N'<missing ID>') ELSE N'' END),
       @priority = MAX(CASE p.status WHEN N'FAILED' THEN 4 WHEN N'DEFERRED' THEN 3
                       WHEN N'SUCCEEDED_WITH_WARNINGS' THEN 2 WHEN N'SUCCEEDED' THEN 1 ELSE 0 END)
FROM prepared p FULL OUTER JOIN submitted s ON s.config_id = p.config_id;

IF @problem <> N''
BEGIN
    SET @message = CONCAT(N'Missing, duplicate or inconsistent terminal result for ', @run_id, N'/', @problem);
    THROW 51125, @message, 1;
END;
IF ISNULL(@priority, 0) = 0 OR @status IS NULL OR @status <> CASE @priority
    WHEN 4 THEN N'PARTIAL_FAILURE' WHEN 3 THEN N'DEFERRED'
    WHEN 2 THEN N'SUCCEEDED_WITH_WARNINGS' WHEN 1 THEN N'SUCCEEDED' END
BEGIN
    SET @message = CONCAT(N'Invalid execution-group status for ', @run_id);
    THROW 51126, @message, 1;
END;

UPDATE control.pipeline_run
SET status = @status,
    result_json = @payload_json,
    result_payload_hash = @hash,
    completed_at = CASE WHEN @status = N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END
WHERE pipeline_run_id = @run_id;
