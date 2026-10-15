"""Deployment-owned SQL mappings for the Bronze manager."""

from __future__ import annotations

from dataclasses import dataclass, fields


@dataclass(frozen=True, slots=True)
class BronzeSqlStatements:
    """SQL for each manager operation, supplied by trusted deployment code.

    Values use named ``:parameters`` and remain bound by the SQL manager. Table and schema
    names belong here. Reads return the documented boundary column aliases;
    writes must preserve atomicity, replay checks, cursor comparison, and lease fencing.
    """

    load_execution_group_configuration: str
    load_configuration_by_ids: str
    allocate_execution_group: str
    save_configuration_snapshot: str
    record_schema_result: str
    claim_bronze_run: str
    load_source_cursor: str
    record_source_boundary: str
    record_quality_result: str
    validate_leases: str
    renew_leases: str
    record_bronze_manifest_result: str
    record_reconciliation_result: str
    advance_source_cursor: str
    record_bronze_run_result: str
    release_leases: str
    record_execution_group_result: str

    def __post_init__(self) -> None:
        for field in fields(self):
            statement = getattr(self, field.name)
            if not isinstance(statement, str) or not statement.strip():
                raise ValueError(f"{field.name} requires a non-empty SQL statement")


def default_bronze_sql(schema: str = "control") -> BronzeSqlStatements:
    """Direct SQL for the bundled table layout, optionally installed under another schema.

    Use ``dataclasses.replace`` to change individual statements, or construct a complete
    ``BronzeSqlStatements`` for another company's ops/audit layout. This function does not
    deploy or rename database objects.
    """

    if not isinstance(schema, str) or not schema.isidentifier() or len(schema) > 128:
        raise ValueError("schema must be a simple SQL identifier")
    payload = (
        "SET NOCOUNT ON;\nSET XACT_ABORT ON;\n"
        "DECLARE @payload_json nvarchar(max) = :payload_json;\n"
    )
    configuration_projection = """
SELECT c.source_to_bronze_config_id, c.dataset_id, c.contract_version,
             c.source_reader_name, c.bronze_writer_ref,
             c.source_object_ref, c.bronze_relation_ref, c.capture_mode, c.capture_method_ref,
             p.bronze_representation, p.schema_ref, p.schema_mode,
             p.schema_columns_json,
             p.watermark_column, p.watermark_initial_value, p.watermark_lookback_seconds,
             COALESCE((SELECT r.rule_id, r.capability_ref, r.rule_order,
                                                JSON_QUERY(r.column_names_json) AS column_names,
                                                r.severity, r.failure_action
                                 FROM metadata.bronze_dq_rule r
                                 WHERE r.source_to_bronze_config_id = c.source_to_bronze_config_id
                                     AND r.enabled = 1
                                 ORDER BY r.rule_order, r.rule_id FOR JSON PATH), N'[]') AS quality_rules_json,
             COALESCE((SELECT r.rule_id, r.capability_ref, r.rule_order,
                                                r.severity, r.failure_action
                                 FROM metadata.bronze_reconciliation_rule r
                                 WHERE r.source_to_bronze_config_id = c.source_to_bronze_config_id
                                     AND r.enabled = 1
                                                                 ORDER BY r.rule_order, r.rule_id FOR JSON PATH), N'[]') AS reconciliation_rules_json
"""
    return BronzeSqlStatements(
        load_execution_group_configuration=configuration_projection + """FROM metadata.execution_group g
JOIN metadata.source_to_bronze_config c ON c.execution_group_id = g.execution_group_id
LEFT JOIN metadata.bronze_policy p
    ON p.source_to_bronze_config_id = c.source_to_bronze_config_id
WHERE g.execution_group_id = :execution_group_id AND g.enabled = 1 AND c.enabled = 1
AND (:config_ids_json IS NULL OR c.source_to_bronze_config_id IN
    (SELECT [value] FROM OPENJSON(:config_ids_json)))
ORDER BY c.source_to_bronze_config_id
""",
        load_configuration_by_ids=configuration_projection + """FROM metadata.source_to_bronze_config c
LEFT JOIN metadata.bronze_policy p
    ON p.source_to_bronze_config_id = c.source_to_bronze_config_id
WHERE c.enabled = 1 AND c.source_to_bronze_config_id IN
    (SELECT [value] FROM OPENJSON(:config_ids_json))
ORDER BY c.source_to_bronze_config_id
""",
                allocate_execution_group=payload + f"""
BEGIN TRANSACTION;
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @group_id nvarchar(128) = JSON_VALUE(@payload_json, '$.execution_group_id');
DECLARE @config_source nvarchar(32) = JSON_VALUE(@payload_json, '$.config_source');
IF @config_source IS NULL OR @config_source NOT IN (N'control_table', N'inline') THROW 51123, 'Invalid configuration source.', 1;
IF @config_source=N'inline' AND @group_id IS NOT NULL THROW 51124, 'Inline execution cannot select a group.', 1;
DECLARE @inputs TABLE (
        source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
        source_object_ref nvarchar(512) NOT NULL,
        source_reader_name nvarchar(128) NOT NULL,
        bronze_relation_ref nvarchar(512) NOT NULL,
        capture_mode nvarchar(32) NOT NULL,
        capture_method_ref nvarchar(128) NOT NULL,
        execution_spec_json nvarchar(max) NOT NULL
);
INSERT @inputs
SELECT source_to_bronze_config_id, source_object_ref, source_reader_name, bronze_relation_ref, capture_mode, capture_method_ref, execution_spec_json
FROM OPENJSON(@payload_json, '$.executions') WITH (
        source_to_bronze_config_id nvarchar(128),
        source_object_ref nvarchar(512),
        source_reader_name nvarchar(128),
        bronze_relation_ref nvarchar(512),
        capture_mode nvarchar(32),
        capture_method_ref nvarchar(128),
        execution_spec_json nvarchar(max) '$.execution_spec' AS JSON
);
IF NOT EXISTS (SELECT 1 FROM [{schema}].pipeline_run WHERE pipeline_run_id = @pipeline_run_id)
BEGIN
        DECLARE @allocated TABLE (source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY);
        IF @config_source=N'control_table'
        BEGIN
            IF @group_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM metadata.execution_group WHERE execution_group_id=@group_id AND enabled=1)
                THROW 51120, 'Execution group is missing or disabled.', 1;
            INSERT @allocated SELECT i.source_to_bronze_config_id FROM @inputs i
            JOIN metadata.source_to_bronze_config c WITH (UPDLOCK, HOLDLOCK)
              ON c.source_to_bronze_config_id=i.source_to_bronze_config_id
             AND (@group_id IS NULL OR c.execution_group_id=@group_id) AND c.enabled=1;
            IF (SELECT COUNT(*) FROM @allocated)<>(SELECT COUNT(*) FROM @inputs)
                THROW 51121, 'Execution configuration changed or is no longer enabled.', 1;
        END
        ELSE
            INSERT @allocated SELECT source_to_bronze_config_id FROM @inputs;
        INSERT [{schema}].pipeline_run (
                pipeline_run_id, execution_group_id, status, config_source, configuration_snapshot_json
        )
        VALUES (
                @pipeline_run_id, @group_id, N'PREPARED', @config_source,
                JSON_QUERY(@payload_json, '$.configuration_snapshot')
        );
        INSERT [{schema}].bronze_run (
                pipeline_run_id, source_to_bronze_config_id, source_object_ref, source_reader_name,
                bronze_relation_ref, capture_mode, capture_method_ref, execution_spec_json, status
        )
        SELECT @pipeline_run_id, i.source_to_bronze_config_id, i.source_object_ref, i.source_reader_name,
               i.bronze_relation_ref, i.capture_mode, i.capture_method_ref, i.execution_spec_json, N'PREPARED'
        FROM @inputs i JOIN @allocated a
          ON a.source_to_bronze_config_id = i.source_to_bronze_config_id;
        SELECT source_to_bronze_config_id
        FROM @allocated ORDER BY source_to_bronze_config_id;
END
ELSE
        THROW 51122, 'Pipeline run identity collision.', 1;
COMMIT TRANSACTION;
""",
                save_configuration_snapshot=payload + f"""
UPDATE [{schema}].pipeline_run
SET configuration_snapshot_json = JSON_QUERY(@payload_json, '$.snapshot')
WHERE pipeline_run_id = JSON_VALUE(@payload_json, '$.pipeline_run_id')
    AND configuration_snapshot_json IS NULL;
IF @@ROWCOUNT <> 1 THROW 51123, 'Configuration snapshot could not be saved.', 1;
""",
        claim_bronze_run=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @worker_id nvarchar(256) = JSON_VALUE(@payload_json, '$.worker_id');
DECLARE @required TABLE (resource_key nvarchar(512) NOT NULL PRIMARY KEY);
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id)
        THROW 51006, 'Table execution does not exist.', 1;
INSERT @required SELECT CONVERT(nvarchar(512), [value]) FROM OPENJSON(@payload_json, '$.lease_resource_keys');
IF EXISTS (SELECT 1 FROM @required r JOIN [{schema}].lease l WITH (UPDLOCK, HOLDLOCK) ON l.resource_key = r.resource_key WHERE l.expires_at > SYSUTCDATETIME() AND (l.owner_run_id <> @pipeline_run_id OR l.owner_id <> @worker_id))
BEGIN SELECT N'CONFLICT' AS claim_status; RETURN; END;
MERGE [{schema}].lease WITH (HOLDLOCK) AS target USING @required AS source ON target.resource_key = source.resource_key
WHEN MATCHED THEN UPDATE SET lease_id = CONVERT(nvarchar(128), NEWID()), owner_run_id = @pipeline_run_id, owner_id = @worker_id, fencing_token = target.fencing_token + 1, expires_at = DATEADD(minute, 10, SYSUTCDATETIME()), updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT (resource_key, lease_id, owner_run_id, owner_id, fencing_token, expires_at, updated_at) VALUES (source.resource_key, CONVERT(nvarchar(128), NEWID()), @pipeline_run_id, @worker_id, 1, DATEADD(minute, 10, SYSUTCDATETIME()), SYSUTCDATETIME());
UPDATE [{schema}].bronze_run SET status = N'RUNNING', worker_id = @worker_id, cursor_lease_enabled = CASE WHEN JSON_VALUE(@payload_json, '$.cursor_lease_enabled')=N'false' THEN 0 ELSE 1 END WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run_attempt WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND worker_id = @worker_id) INSERT [{schema}].bronze_run_attempt (pipeline_run_id, source_to_bronze_config_id, worker_id, status, claimed_at) VALUES (@pipeline_run_id, @config_id, @worker_id, N'RUNNING', SYSUTCDATETIME());
SELECT N'CLAIMED' AS claim_status, l.resource_key, l.lease_id, l.owner_run_id, l.owner_id, l.fencing_token, CONVERT(nvarchar(40), l.expires_at, 127) + N'Z' AS expires_at FROM [{schema}].lease l JOIN @required r ON r.resource_key = l.resource_key ORDER BY l.resource_key;
""",
                load_source_cursor=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @expected int = (SELECT COUNT(*) FROM OPENJSON(@payload_json, '$.leases'));
IF @expected = 0 AND ISNULL(JSON_VALUE(@payload_json, '$.cursor_lease_enabled'), N'true') <> N'false' THROW 51009, 'Cursor read requires a held lease.', 1;
IF EXISTS (
        SELECT 1
        FROM OPENJSON(@payload_json, '$.leases') WITH (
                resource_key nvarchar(512), lease_id nvarchar(128), owner_run_id nvarchar(128),
                owner_id nvarchar(256), fencing_token bigint
        ) e
        LEFT JOIN [{schema}].lease a WITH (UPDLOCK, HOLDLOCK) ON a.resource_key = e.resource_key
        WHERE a.resource_key IS NULL OR a.lease_id <> e.lease_id OR a.owner_run_id <> e.owner_run_id
           OR a.owner_id <> e.owner_id OR a.fencing_token <> e.fencing_token
           OR a.expires_at <= SYSUTCDATETIME()
) THROW 51009, 'Lease fencing validation failed before cursor read.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id)
        THROW 51006, 'Table execution does not exist for cursor read.', 1;
SELECT cursor_schema_ref, cursor_payload AS cursor_payload_json, row_version
FROM [{schema}].source_cursor WITH (UPDLOCK, HOLDLOCK)
WHERE source_to_bronze_config_id = @config_id;
""",
        record_source_boundary=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @boundary nvarchar(max) = JSON_QUERY(@payload_json, '$.boundary');
DECLARE @cursor_version bigint = TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.cursor_row_version'));
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
UPDATE [{schema}].bronze_run SET source_boundary_json = @boundary, source_boundary_payload_hash = @hash, source_boundary_cursor_row_version = @cursor_version WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND source_boundary_payload_hash IS NULL;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) THROW 51007, 'Table execution does not exist.', 1;
SELECT source_boundary_json, source_boundary_cursor_row_version FROM [{schema}].bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id;
""",
        record_schema_result=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) THROW 51104, 'Schema evidence table execution does not exist.', 1;
IF EXISTS (SELECT 1 FROM [{schema}].bronze_schema_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51105, 'Conflicting schema-result replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_schema_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [{schema}].bronze_schema_result (pipeline_run_id, source_to_bronze_config_id, schema_ref, status, actual_columns_json, detail, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.schema_ref'), JSON_VALUE(@payload_json, '$.status'), JSON_QUERY(@payload_json, '$.actual_columns'), JSON_VALUE(@payload_json, '$.detail'), @payload_json, @hash);
INSERT [{schema}].audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_SCHEMA_RECORDED', @hash); END;
""",
        record_quality_result=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF EXISTS (SELECT 1 FROM [{schema}].bronze_quality_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51008, 'Conflicting quality-result replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_quality_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [{schema}].bronze_quality_result (pipeline_run_id, source_to_bronze_config_id, overall_status, evaluated_rows, accepted_rows, quarantined_rows, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.overall_status'), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.evaluated_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.accepted_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.quarantined_rows')), @payload_json, @hash);
INSERT [{schema}].bronze_quality_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref) SELECT @pipeline_run_id, @config_id, rule_id, status, passed_rows, failed_rows, severity, evidence_ref FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), status nvarchar(32), passed_rows bigint, failed_rows bigint, severity nvarchar(16), evidence_ref nvarchar(1024));
INSERT [{schema}].bronze_quality_violation_ref (pipeline_run_id, source_to_bronze_config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref) SELECT @pipeline_run_id, @config_id, violation_id, rule_id, violation_code, record_identity_ref, evidence_ref FROM OPENJSON(@payload_json, '$.violations') WITH (violation_id nvarchar(128), rule_id nvarchar(128), violation_code nvarchar(128), record_identity_ref nvarchar(1024), evidence_ref nvarchar(1024));
INSERT [{schema}].audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_QUALITY_RECORDED', @hash); END;
""",
        validate_leases=payload + f"""
IF EXISTS (SELECT 1 FROM OPENJSON(@payload_json, '$.leases') WITH (resource_key nvarchar(512), lease_id nvarchar(128), owner_run_id nvarchar(128), owner_id nvarchar(256), fencing_token bigint) e LEFT JOIN [{schema}].lease a ON a.resource_key = e.resource_key WHERE a.resource_key IS NULL OR a.lease_id <> e.lease_id OR a.owner_run_id <> e.owner_run_id OR a.owner_id <> e.owner_id OR a.fencing_token <> e.fencing_token OR a.expires_at <= SYSUTCDATETIME()) THROW 51009, 'Lease fencing validation failed.', 1;
""",
        renew_leases=payload + f"""
DECLARE @expected int = (SELECT COUNT(*) FROM OPENJSON(@payload_json, '$.leases'));
UPDATE a SET expires_at = DATEADD(minute, 10, SYSUTCDATETIME()), updated_at = SYSUTCDATETIME() FROM [{schema}].lease a JOIN OPENJSON(@payload_json, '$.leases') WITH (resource_key nvarchar(512), lease_id nvarchar(128), owner_run_id nvarchar(128), owner_id nvarchar(256), fencing_token bigint) e ON e.resource_key = a.resource_key WHERE a.lease_id = e.lease_id AND a.owner_run_id = e.owner_run_id AND a.owner_id = e.owner_id AND a.fencing_token = e.fencing_token AND a.expires_at > SYSUTCDATETIME();
IF @@ROWCOUNT <> @expected THROW 51021, 'Lease renewal fencing failed.', 1;
""",
        record_bronze_manifest_result=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) THROW 51031, 'Manifest does not belong to prepared table execution.', 1;
IF EXISTS (SELECT 1 FROM [{schema}].bronze_manifest WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51010, 'Conflicting manifest replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_manifest WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [{schema}].bronze_manifest (pipeline_run_id, source_to_bronze_config_id, bronze_relation_ref, completion_state, source_boundary_ref, delta_version, selected_rows, published_rows, rejected_rows, target_commit_ref, evidence_ref, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.bronze_relation_ref'), JSON_VALUE(@payload_json, '$.completion_state'), JSON_VALUE(@payload_json, '$.source_boundary_ref'), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.delta_version')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.selected_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.published_rows')), TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.rejected_rows')), JSON_VALUE(@payload_json, '$.target_commit_ref'), JSON_VALUE(@payload_json, '$.evidence_ref'), @payload_json, @hash);
INSERT [{schema}].audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_MANIFEST_RECORDED', @hash); END;
""",
        record_reconciliation_result=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF EXISTS (SELECT 1 FROM [{schema}].bronze_reconciliation_result WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id AND payload_hash <> @hash) THROW 51011, 'Conflicting reconciliation replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_reconciliation_result WHERE pipeline_run_id = @pipeline_run_id AND source_to_bronze_config_id = @config_id) BEGIN
INSERT [{schema}].bronze_reconciliation_result (pipeline_run_id, source_to_bronze_config_id, status, passed, evidence_ref, result_json, payload_hash) VALUES (@pipeline_run_id, @config_id, JSON_VALUE(@payload_json, '$.status'), TRY_CONVERT(bit, JSON_VALUE(@payload_json, '$.passed')), JSON_VALUE(@payload_json, '$.evidence_ref'), @payload_json, @hash);
INSERT [{schema}].bronze_reconciliation_rule_result (pipeline_run_id, source_to_bronze_config_id, rule_id, passed, expected_rows, actual_rows, detail, severity) SELECT @pipeline_run_id, @config_id, rule_id, passed, expected_rows, actual_rows, detail, severity FROM OPENJSON(@payload_json, '$.rule_results') WITH (rule_id nvarchar(128), passed bit, expected_rows bigint, actual_rows bigint, detail nvarchar(1024), severity nvarchar(16));
INSERT [{schema}].audit_event (pipeline_run_id, source_to_bronze_config_id, event_type, payload_hash) VALUES (@pipeline_run_id, @config_id, N'BRONZE_RECONCILIATION_RECORDED', @hash); END;
""",
        advance_source_cursor=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @expected bigint = TRY_CONVERT(bigint, JSON_VALUE(@payload_json, '$.expected_row_version'));
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id AND capture_mode=N'WATERMARK') THROW 51038, 'Cursor advancement requires WATERMARK capture.', 1;
IF NOT EXISTS (SELECT 1 FROM OPENJSON(@payload_json, '$.leases')) AND ISNULL(JSON_VALUE(@payload_json, '$.cursor_lease_enabled'), N'true') <> N'false' THROW 51009, 'Cursor advancement requires a held lease.', 1;
IF EXISTS (SELECT 1 FROM OPENJSON(@payload_json, '$.leases') WITH (resource_key nvarchar(512), lease_id nvarchar(128), owner_run_id nvarchar(128), owner_id nvarchar(256), fencing_token bigint) e LEFT JOIN [{schema}].lease a ON a.resource_key=e.resource_key WHERE a.resource_key IS NULL OR a.lease_id<>e.lease_id OR a.owner_run_id<>e.owner_run_id OR a.owner_id<>e.owner_id OR a.fencing_token<>e.fencing_token OR a.expires_at<=SYSUTCDATETIME()) THROW 51009, 'Lease fencing validation failed.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run r JOIN [{schema}].bronze_manifest m ON m.pipeline_run_id=r.pipeline_run_id AND m.source_to_bronze_config_id=r.source_to_bronze_config_id JOIN [{schema}].bronze_reconciliation_result q ON q.pipeline_run_id=r.pipeline_run_id AND q.source_to_bronze_config_id=r.source_to_bronze_config_id WHERE r.pipeline_run_id=@pipeline_run_id AND r.source_to_bronze_config_id=@config_id AND m.completion_state=N'COMPLETE' AND q.passed=1) THROW 51037, 'Cursor requires complete publication and successful reconciliation.', 1;
IF @expected=0 AND NOT EXISTS (SELECT 1 FROM [{schema}].source_cursor WITH (UPDLOCK, HOLDLOCK) WHERE source_to_bronze_config_id=@config_id) INSERT [{schema}].source_cursor (source_to_bronze_config_id,cursor_schema_ref,cursor_payload,last_pipeline_run_id,row_version,updated_at) VALUES (@config_id,JSON_VALUE(@payload_json,'$.cursor_schema_ref'),JSON_QUERY(@payload_json,'$.cursor_payload'),@pipeline_run_id,1,SYSUTCDATETIME());
ELSE BEGIN UPDATE [{schema}].source_cursor SET cursor_schema_ref=JSON_VALUE(@payload_json,'$.cursor_schema_ref'),cursor_payload=JSON_QUERY(@payload_json,'$.cursor_payload'),last_pipeline_run_id=@pipeline_run_id,row_version=row_version+1,updated_at=SYSUTCDATETIME() WHERE source_to_bronze_config_id=@config_id AND row_version=@expected; IF @@ROWCOUNT<>1 THROW 51012, 'Source cursor compare-and-swap failed.', 1; END;
UPDATE [{schema}].bronze_run SET cursor_completed=1 WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id;
""",
        record_bronze_run_result=payload + f"""
DECLARE @pipeline_run_id nvarchar(128) = JSON_VALUE(@payload_json, '$.pipeline_run_id');
DECLARE @config_id nvarchar(128) = JSON_VALUE(@payload_json, '$.source_to_bronze_config_id');
DECLARE @worker_id nvarchar(256) = JSON_VALUE(@payload_json, '$.worker_id');
DECLARE @hash char(64) = CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), @payload_json)), 2);
IF JSON_VALUE(@payload_json, '$.status') IN (N'SUCCEEDED', N'SUCCEEDED_WITH_WARNINGS') AND NOT EXISTS (
                                SELECT 1
                                FROM [{schema}].bronze_run r
                                JOIN [{schema}].bronze_manifest m
                                        ON m.pipeline_run_id=r.pipeline_run_id
                                 AND m.source_to_bronze_config_id=r.source_to_bronze_config_id
                                JOIN [{schema}].bronze_reconciliation_result q
                                        ON q.pipeline_run_id=r.pipeline_run_id
                                 AND q.source_to_bronze_config_id=r.source_to_bronze_config_id
                                WHERE r.pipeline_run_id=@pipeline_run_id
                                        AND r.source_to_bronze_config_id=@config_id
                                        AND m.completion_state=N'COMPLETE'
                                        AND q.passed=1
                                        AND (r.capture_mode=N'FULL' OR (r.capture_mode=N'WATERMARK' AND r.cursor_completed=1))
) THROW 51039, 'Successful table execution requires publication, reconciliation, and valid capture-mode completion.', 1;
IF EXISTS (SELECT 1 FROM [{schema}].bronze_run_attempt WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id AND worker_id=@worker_id AND result_payload_hash IS NOT NULL AND result_payload_hash<>@hash) THROW 51013, 'Conflicting terminal-result replay.', 1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].bronze_run_attempt WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id AND worker_id=@worker_id) INSERT [{schema}].bronze_run_attempt (pipeline_run_id,source_to_bronze_config_id,worker_id,status,claimed_at) VALUES (@pipeline_run_id,@config_id,@worker_id,N'RUNNING',SYSUTCDATETIME());
UPDATE [{schema}].bronze_run_attempt SET status=JSON_VALUE(@payload_json,'$.status'),result_json=@payload_json,result_payload_hash=@hash,completed_at=SYSUTCDATETIME() WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id AND worker_id=@worker_id AND (result_payload_hash IS NULL OR result_payload_hash=@hash);
UPDATE [{schema}].bronze_run SET status=JSON_VALUE(@payload_json,'$.status'),result_json=@payload_json,result_payload_hash=@hash,completed_at=CASE WHEN JSON_VALUE(@payload_json,'$.status')=N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id;
IF NOT EXISTS (SELECT 1 FROM [{schema}].audit_event WHERE pipeline_run_id=@pipeline_run_id AND source_to_bronze_config_id=@config_id AND event_type=N'BRONZE_ATTEMPT_TERMINAL:'+@worker_id AND payload_hash=@hash) INSERT [{schema}].audit_event (pipeline_run_id,source_to_bronze_config_id,event_type,payload_hash) VALUES (@pipeline_run_id,@config_id,N'BRONZE_ATTEMPT_TERMINAL:'+@worker_id,@hash);
""",
        release_leases=payload + f"""
UPDATE a SET expires_at=SYSUTCDATETIME(),updated_at=SYSUTCDATETIME() FROM [{schema}].lease a JOIN OPENJSON(@payload_json,'$.leases') WITH (resource_key nvarchar(512),lease_id nvarchar(128),owner_run_id nvarchar(128),owner_id nvarchar(256),fencing_token bigint) e ON e.resource_key=a.resource_key WHERE a.lease_id=e.lease_id AND a.owner_run_id=e.owner_run_id AND a.owner_id=e.owner_id AND a.fencing_token=e.fencing_token;
""",
        record_execution_group_result=payload + f"""
DECLARE @run_id nvarchar(128)=JSON_VALUE(@payload_json,'$.pipeline_run_id');
DECLARE @worker_id nvarchar(256)=JSON_VALUE(@payload_json,'$.worker_id');
DECLARE @hash char(64)=CONVERT(varchar(64),HASHBYTES('SHA2_256',CONVERT(varbinary(max),@payload_json)),2);
IF EXISTS (SELECT 1 FROM [{schema}].pipeline_run_attempt WITH (UPDLOCK, HOLDLOCK) WHERE pipeline_run_id=@run_id AND worker_id=@worker_id AND result_payload_hash<>@hash) THROW 51014,'Conflicting execution-group replay.',1;
IF NOT EXISTS (SELECT 1 FROM [{schema}].pipeline_run_attempt WHERE pipeline_run_id=@run_id AND worker_id=@worker_id) INSERT [{schema}].pipeline_run_attempt (pipeline_run_id,worker_id,status,result_json,result_payload_hash,completed_at) VALUES (@run_id,@worker_id,JSON_VALUE(@payload_json,'$.status'),@payload_json,@hash,SYSUTCDATETIME());
UPDATE [{schema}].pipeline_run SET status=JSON_VALUE(@payload_json,'$.status'),result_json=@payload_json,result_payload_hash=@hash,completed_at=CASE WHEN JSON_VALUE(@payload_json,'$.status')=N'DEFERRED' THEN NULL ELSE SYSUTCDATETIME() END WHERE pipeline_run_id=@run_id;
""",
    )


__all__ = ["BronzeSqlStatements", "default_bronze_sql"]
