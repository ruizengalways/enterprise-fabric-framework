SELECT c.source_to_bronze_config_id,
             c.source_reader, c.bronze_writer,
             c.source_ref, c.bronze_target, c.read_mode,
             c.reader_options_json
FROM metadata.source_to_bronze_config c
WHERE c.enabled = 1 AND c.source_to_bronze_config_id IN
    (SELECT [value] FROM OPENJSON(:config_ids_json))
ORDER BY c.source_to_bronze_config_id
