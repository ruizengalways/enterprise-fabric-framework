SET XACT_ABORT ON;
BEGIN TRANSACTION;

IF NOT EXISTS (
    SELECT 1 FROM metadata.execution_group WITH (UPDLOCK, HOLDLOCK)
    WHERE execution_group_id = N'local_mssql'
)
    INSERT metadata.execution_group (execution_group_id, execution_group_name)
    VALUES (N'local_mssql', N'Local MSSQL');

-- Reapplying the fixture also updates managed mode and options on an existing development volume.
MERGE metadata.source_to_bronze_config WITH (HOLDLOCK) AS target
USING (
    SELECT v.config_id, v.config_name, N'local_mssql',
           N'local_mssql_jdbc', N'dbo.local_mssql_records', v.read_mode, v.target, N'delta_event_log@1',
           CASE WHEN v.read_mode = N'INCREMENTAL'
               THEN N'{"cursor_policy":"TIMESTAMP","cursor_column":"modified_at","initial_value":"2000-01-01T00:00:00Z","lookback_seconds":0}'
               ELSE N'{}' END
    FROM (VALUES
        (N'local_mssql_full', N'Local MSSQL full', N'bronze_local_mssql_full', N'FULL'),
        (N'local_mssql_watermark', N'Local MSSQL watermark', N'bronze_local_mssql_watermark', N'INCREMENTAL')
    ) v(config_id, config_name, target, read_mode)
) AS seed (
    source_to_bronze_config_id, source_to_bronze_config_name, execution_group_id,
    source_reader, source_ref, read_mode, bronze_target, bronze_writer, reader_options_json
)
ON target.source_to_bronze_config_id = seed.source_to_bronze_config_id
WHEN MATCHED AND (target.read_mode <> seed.read_mode OR target.reader_options_json <> seed.reader_options_json)
    THEN UPDATE SET read_mode = seed.read_mode, reader_options_json = seed.reader_options_json,
                    updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT (
    source_to_bronze_config_id, source_to_bronze_config_name, execution_group_id,
    source_reader, source_ref, read_mode, bronze_target, bronze_writer, reader_options_json
) VALUES (
    seed.source_to_bronze_config_id, seed.source_to_bronze_config_name, seed.execution_group_id,
    seed.source_reader, seed.source_ref, seed.read_mode, seed.bronze_target, seed.bronze_writer, seed.reader_options_json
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
