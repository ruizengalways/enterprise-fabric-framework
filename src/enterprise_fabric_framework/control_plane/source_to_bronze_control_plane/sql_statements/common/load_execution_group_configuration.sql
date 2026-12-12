SELECT c.source_to_bronze_config_id,
             c.source_reader, c.bronze_writer,
             c.source_ref, c.bronze_target, c.read_mode,
             c.reader_options_json
FROM metadata.execution_group g
JOIN metadata.source_to_bronze_config c ON c.execution_group_id = g.execution_group_id
WHERE g.execution_group_id = :execution_group_id AND g.enabled = 1 AND c.enabled = 1
AND (:config_ids_json IS NULL OR c.source_to_bronze_config_id IN
    (SELECT [value] FROM OPENJSON(:config_ids_json)))
ORDER BY c.source_to_bronze_config_id
