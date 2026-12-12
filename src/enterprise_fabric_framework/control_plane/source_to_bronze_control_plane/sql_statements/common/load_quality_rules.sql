SELECT ids.value AS source_to_bronze_config_id,
       COALESCE((SELECT r.rule_id, r.capability_ref, r.rule_order, JSON_QUERY(r.column_names_json) AS column_names, r.severity, r.failure_action
        FROM metadata.source_to_bronze_dq_rule r
        WHERE r.source_to_bronze_config_id = ids.value AND r.enabled = 1
        ORDER BY r.rule_order, r.rule_id FOR JSON PATH), N'[]') AS quality_rules_json
FROM OPENJSON(:config_ids_json) ids;
