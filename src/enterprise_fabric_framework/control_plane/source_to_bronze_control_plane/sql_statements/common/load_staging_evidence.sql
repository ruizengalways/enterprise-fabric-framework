SELECT pipeline_run_id, source_to_bronze_config_id, batch_ref,
       JSON_VALUE(execution_spec_json, '$.features.staging_root') AS staging_root,
       staging_path, staging_delta_version
FROM control.source_to_bronze_run
WHERE pipeline_run_id = :pipeline_run_id AND source_to_bronze_config_id = :source_to_bronze_config_id
  AND batch_ref = :batch_ref AND captured_batch_hash IS NOT NULL
  AND staging_path IS NOT NULL AND staging_delta_version IS NOT NULL;
