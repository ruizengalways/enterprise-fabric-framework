-- Wait for any in-flight write on this execution, including under read committed snapshot.
SELECT pipeline_run_id, source_to_bronze_config_id, batch_ref,
       CAST(checkpoint_committed AS int) AS checkpoint_committed
FROM control.source_to_bronze_run WITH (READCOMMITTEDLOCK)
WHERE pipeline_run_id = :pipeline_run_id AND source_to_bronze_config_id = :source_to_bronze_config_id
  AND batch_ref = :batch_ref AND requires_checkpoint = 1 AND captured_batch_hash IS NOT NULL;
