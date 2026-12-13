SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @payload nvarchar(max) = :payload_json;
DECLARE @run_id nvarchar(4000) = JSON_VALUE(@payload, '$.pipeline_run_id');
DECLARE @config_id nvarchar(4000) = JSON_VALUE(@payload, '$.source_to_bronze_config_id');
DECLARE @batch_ref nvarchar(4000) = JSON_VALUE(@payload, '$.batch_ref');
DECLARE @cursor_schema_ref nvarchar(128) = JSON_VALUE(@payload, '$.next_position.schema_ref');
DECLARE @cursor_payload nvarchar(max) = JSON_QUERY(@payload, '$.next_position.payload');
DECLARE @staging_path nvarchar(4000) = JSON_VALUE(@payload, '$.staging_path');
DECLARE @staging_version bigint = JSON_VALUE(@payload, '$.staging_delta_version');
DECLARE @staging_root nvarchar(4000), @suffix nvarchar(4000) = :staging_suffix;
DECLARE @hash binary(32) = HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload));
DECLARE @recorded_hash binary(32), @status nvarchar(32), @requires_checkpoint bit;

SELECT @staging_root = JSON_VALUE(execution_spec_json, '$.features.staging_root'),
       @recorded_hash = captured_batch_hash, @status = status, @requires_checkpoint = requires_checkpoint
FROM control.source_to_bronze_run WITH (UPDLOCK, HOLDLOCK)
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id AND batch_ref = @batch_ref
  AND CONVERT(varbinary(max), pipeline_run_id) = CONVERT(varbinary(max), @run_id)
  AND CONVERT(varbinary(max), source_to_bronze_config_id) = CONVERT(varbinary(max), @config_id)
  AND CONVERT(varbinary(max), batch_ref) = CONVERT(varbinary(max), @batch_ref);

IF @recorded_hash IS NOT NULL AND @recorded_hash <> @hash
    THROW 51007, 'Conflicting captured batch replay.', 1;
IF @status IS NULL
    THROW 51007, 'Captured batch requires a matching running read plan.', 1;

IF (@staging_root IS NULL AND (@staging_path IS NOT NULL OR @staging_version IS NOT NULL))
    OR (@staging_root IS NOT NULL AND (
        @staging_path IS NULL OR @staging_version IS NULL OR @staging_version <> 0
        OR @suffix IS NULL OR DATALENGTH(@staging_path) > 4096
        OR CONVERT(varbinary(max), @staging_path) <> CONVERT(varbinary(max), @staging_root + @suffix)))
    THROW 51007, 'Staging evidence does not match the frozen configuration.', 1;

IF @recorded_hash = @hash RETURN;
IF @status <> N'RUNNING' OR @requires_checkpoint IS NULL
    THROW 51007, 'Captured batch requires a matching running read plan.', 1;
IF (@requires_checkpoint = 1 AND (
        @cursor_schema_ref IS NULL OR @cursor_payload IS NULL OR ISJSON(@cursor_payload, OBJECT) <> 1))
    OR (@requires_checkpoint = 0 AND JSON_QUERY(@payload, '$.next_position') IS NOT NULL)
    THROW 51007, 'Captured batch checkpoint does not match run capabilities.', 1;

UPDATE control.source_to_bronze_run
SET captured_batch_hash = @hash, next_cursor_schema_ref = @cursor_schema_ref,
    next_cursor_payload = @cursor_payload, staging_path = @staging_path, staging_delta_version = @staging_version
WHERE pipeline_run_id = @run_id AND source_to_bronze_config_id = @config_id;
