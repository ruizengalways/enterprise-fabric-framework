SELECT source_to_bronze_config_id, schema_ref, schema_mode, schema_columns_json
FROM metadata.source_to_bronze_schema_policy
WHERE source_to_bronze_config_id IN (SELECT value FROM OPENJSON(:config_ids_json));
