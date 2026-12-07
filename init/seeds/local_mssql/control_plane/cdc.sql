SET XACT_ABORT ON;
BEGIN TRANSACTION;

IF NOT EXISTS (
    SELECT 1 FROM metadata.execution_group WITH (UPDLOCK, HOLDLOCK)
    WHERE execution_group_id = N'local_mssql_cdc'
)
    INSERT metadata.execution_group (execution_group_id, group_name)
    VALUES (N'local_mssql_cdc', N'Local MSSQL customer changes');

INSERT metadata.source_to_bronze_config (
    source_to_bronze_config_id, execution_group_id,
    source_reader, source_ref, read_mode, bronze_target, bronze_writer
)
SELECT v.config_id, N'local_mssql_cdc',
       v.reader_name, v.source_ref, v.read_mode, v.target, N'delta_event_log@1'
FROM (VALUES
    (N'local_mssql_customer_cdc', N'sql_server_cdc', N'dbo_customer',
     N'bronze_local_mssql_customer_cdc', N'CDC'),
    (N'local_mssql_customer_watermark', N'local_mssql_cdc_jdbc', N'dbo.customer_soft_delete',
     N'bronze_local_mssql_customer_watermark', N'WATERMARK')
) v(config_id, reader_name, source_ref, target, read_mode)
WHERE NOT EXISTS (
    SELECT 1 FROM metadata.source_to_bronze_config c WHERE c.source_to_bronze_config_id = v.config_id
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

INSERT metadata.source_to_bronze_watermark_policy (
    source_to_bronze_config_id, watermark_column, initial_watermark_utc
)
SELECT c.source_to_bronze_config_id, N'updated_at', '2000-01-01T00:00:00'
FROM metadata.source_to_bronze_config c
WHERE c.source_to_bronze_config_id = N'local_mssql_customer_watermark' AND c.read_mode = N'WATERMARK'
AND NOT EXISTS (
    SELECT 1 FROM metadata.source_to_bronze_watermark_policy p
    WHERE p.source_to_bronze_config_id = c.source_to_bronze_config_id
);

COMMIT TRANSACTION;
