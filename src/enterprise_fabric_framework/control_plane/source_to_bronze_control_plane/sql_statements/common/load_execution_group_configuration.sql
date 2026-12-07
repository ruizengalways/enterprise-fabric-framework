SELECT c.source_to_bronze_config_id,
             c.source_reader, c.bronze_writer,
             c.source_ref, c.bronze_target, c.read_mode,
             p.schema_ref, p.schema_mode,
             p.schema_columns_json,
             w.watermark_column,
             CONVERT(nvarchar(33), w.initial_watermark_utc, 126) + N'Z' AS watermark_initial_value,
             COALESCE(w.lookback_seconds, 0) AS watermark_lookback_seconds,
             COALESCE((SELECT r.rule_id, r.capability_ref, r.rule_order,
                                                JSON_QUERY(r.column_names_json) AS column_names,
                                                r.severity, r.failure_action
                                 FROM metadata.source_to_bronze_dq_rule r
                                 WHERE r.source_to_bronze_config_id = c.source_to_bronze_config_id
                                     AND r.enabled = 1
                                 ORDER BY r.rule_order, r.rule_id FOR JSON PATH), N'[]') AS quality_rules_json,
             COALESCE((SELECT r.rule_id, r.capability_ref, r.rule_order,
                                                r.severity, r.failure_action
                                 FROM metadata.source_to_bronze_reconciliation_rule r
                                 WHERE r.source_to_bronze_config_id = c.source_to_bronze_config_id
                                     AND r.enabled = 1
                                                                 ORDER BY r.rule_order, r.rule_id FOR JSON PATH), N'[]') AS reconciliation_rules_json
FROM metadata.execution_group g
JOIN metadata.source_to_bronze_config c ON c.execution_group_id = g.execution_group_id
LEFT JOIN metadata.source_to_bronze_schema_policy p
    ON p.source_to_bronze_config_id = c.source_to_bronze_config_id
LEFT JOIN metadata.source_to_bronze_watermark_policy w
    ON w.source_to_bronze_config_id = c.source_to_bronze_config_id
WHERE g.execution_group_id = :execution_group_id AND g.enabled = 1 AND c.enabled = 1
AND (:config_ids_json IS NULL OR c.source_to_bronze_config_id IN
    (SELECT [value] FROM OPENJSON(:config_ids_json)))
ORDER BY c.source_to_bronze_config_id
