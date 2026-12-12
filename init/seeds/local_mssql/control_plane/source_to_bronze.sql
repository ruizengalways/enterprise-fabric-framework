SET XACT_ABORT ON;
BEGIN TRANSACTION;

IF NOT EXISTS (
    SELECT 1 FROM metadata.execution_group WITH (UPDLOCK, HOLDLOCK)
    WHERE execution_group_id = N'local_mssql'
)
    INSERT metadata.execution_group (execution_group_id, execution_group_name)
    VALUES (N'local_mssql', N'Local MSSQL');

INSERT metadata.source_to_bronze_config (
    source_to_bronze_config_id, source_to_bronze_config_name, execution_group_id,
    source_reader, source_ref, read_mode, bronze_target, bronze_writer, reader_options_json
)
SELECT v.config_id, v.config_name, N'local_mssql',
       N'local_mssql_jdbc', N'dbo.local_mssql_records', v.read_mode, v.target, N'delta_event_log@1',
       CASE WHEN v.read_mode = N'WATERMARK'
           THEN N'{"watermark_column":"modified_at","initial_watermark_utc":"2000-01-01T00:00:00Z","lookback_seconds":0}'
           ELSE N'{}' END
FROM (VALUES
    (N'local_mssql_full', N'Local MSSQL full', N'bronze_local_mssql_full', N'FULL'),
    (N'local_mssql_watermark', N'Local MSSQL watermark', N'bronze_local_mssql_watermark', N'WATERMARK')
) v(config_id, config_name, target, read_mode)
WHERE NOT EXISTS (
    SELECT 1 FROM metadata.source_to_bronze_config c WHERE c.source_to_bronze_config_id = v.config_id
);

INSERT metadata.source_to_bronze_schema_policy (
    source_to_bronze_config_id, schema_ref, schema_mode, schema_columns_json
)
SELECT c.source_to_bronze_config_id, N'local_mssql_records@1', N'STRICT',
       N'[{"name":"record_id","data_type":"int","nullable":true},{"name":"modified_at","data_type":"timestamp","nullable":true}]'
FROM metadata.source_to_bronze_config c
WHERE c.source_to_bronze_config_id IN (N'local_mssql_full', N'local_mssql_watermark')
AND NOT EXISTS (
    SELECT 1 FROM metadata.source_to_bronze_schema_policy p WHERE p.source_to_bronze_config_id = c.source_to_bronze_config_id
);

COMMIT TRANSACTION;
