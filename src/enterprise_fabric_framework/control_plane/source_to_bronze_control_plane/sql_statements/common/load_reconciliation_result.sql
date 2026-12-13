SELECT r.pipeline_run_id, r.source_to_bronze_config_id, r.batch_ref, r.status, e.result_json
FROM control.source_to_bronze_run r
LEFT JOIN control.source_to_bronze_reconciliation_result e
    ON e.pipeline_run_id = r.pipeline_run_id AND e.source_to_bronze_config_id = r.source_to_bronze_config_id
WHERE r.pipeline_run_id = :pipeline_run_id AND r.source_to_bronze_config_id = :source_to_bronze_config_id
    AND r.batch_ref = :batch_ref AND r.captured_batch_hash IS NOT NULL;
