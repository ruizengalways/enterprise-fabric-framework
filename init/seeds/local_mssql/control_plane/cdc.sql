SET XACT_ABORT ON;
BEGIN TRANSACTION;

IF NOT EXISTS (
    SELECT 1 FROM metadata.execution_group WITH (UPDLOCK, HOLDLOCK)
    WHERE execution_group_id = N'local_mssql_cdc'
)
    INSERT metadata.execution_group (execution_group_id, execution_group_name)
    VALUES (N'local_mssql_cdc', N'Local MSSQL customer changes');

-- Reapplying the fixture also updates managed mode and options on an existing development volume.
MERGE metadata.source_to_bronze_config WITH (HOLDLOCK) AS target
USING (
    SELECT v.config_id, v.config_name, N'local_mssql_cdc',
           v.reader_name, v.source_ref, v.read_mode, v.target, N'delta_event_log@1',
           CASE WHEN v.reader_name = N'sql_server_cdc' THEN N'{"cursor_policy":"LSN"}'
               ELSE N'{"cursor_policy":"TIMESTAMP","cursor_column":"updated_at","initial_value":"2000-01-01T00:00:00Z","lookback_seconds":0}'
           END
    FROM (VALUES
        (N'local_mssql_customer_cdc', N'Local MSSQL customer CDC', N'sql_server_cdc', N'dbo_customer',
         N'bronze_local_mssql_customer_cdc', N'INCREMENTAL'),
        (N'local_mssql_customer_watermark', N'Local MSSQL customer watermark', N'local_mssql_cdc_jdbc',
         N'dbo.customer_soft_delete',
         N'bronze_local_mssql_customer_watermark', N'INCREMENTAL')
    ) v(config_id, config_name, reader_name, source_ref, target, read_mode)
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
SELECT v.config_id, v.schema_ref, N'STRICT', v.columns_json
FROM (VALUES
    (N'local_mssql_customer_cdc', N'local_mssql_customer_cdc@1',
     N'[{"name":"__$start_lsn","data_type":"binary","nullable":true},{"name":"__$seqval","data_type":"binary","nullable":true},{"name":"__$operation","data_type":"int","nullable":true},{"name":"__$update_mask","data_type":"binary","nullable":true},{"name":"customer_id","data_type":"bigint","nullable":true},{"name":"status","data_type":"string","nullable":true},{"name":"created_at","data_type":"timestamp","nullable":true},{"name":"updated_at","data_type":"timestamp","nullable":true}]'),
    (N'local_mssql_customer_watermark', N'local_mssql_customer_soft_delete@1',
     N'[{"name":"customer_id","data_type":"bigint","nullable":true},{"name":"status","data_type":"string","nullable":true},{"name":"created_at","data_type":"timestamp","nullable":true},{"name":"updated_at","data_type":"timestamp","nullable":true},{"name":"is_deleted","data_type":"boolean","nullable":true}]')
) v(config_id, schema_ref, columns_json)
WHERE NOT EXISTS (
    SELECT 1 FROM metadata.source_to_bronze_schema_policy p WHERE p.source_to_bronze_config_id = v.config_id
);

COMMIT TRANSACTION;
