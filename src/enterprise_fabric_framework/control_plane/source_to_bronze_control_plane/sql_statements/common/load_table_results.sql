SELECT pipeline_run_id, source_to_bronze_config_id, status, result_json
FROM control.source_to_bronze_run
WHERE pipeline_run_id = :pipeline_run_id;
