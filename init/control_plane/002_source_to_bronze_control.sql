/* Source-to-Bronze run, evidence, and checkpoint tables. Apply after 001_source_to_bronze_metadata.sql. */
SET XACT_ABORT ON;
GO

IF SCHEMA_ID(N'control') IS NULL EXEC(N'CREATE SCHEMA control');
GO

IF OBJECT_ID(N'control.pipeline_run', N'U') IS NULL
CREATE TABLE control.pipeline_run (
    pipeline_run_id nvarchar(128) NOT NULL PRIMARY KEY,
    execution_group_id nvarchar(128) NULL,
    status nvarchar(32) NOT NULL,
    orchestrator nvarchar(32) NULL,
    orchestrator_run_id nvarchar(128) NULL,
    orchestrator_step_run_id nvarchar(128) NULL,
    result_json nvarchar(max) NULL,
    result_payload_hash char(64) NULL,
    created_at datetime2(6) NOT NULL CONSTRAINT DF_pipeline_created DEFAULT SYSUTCDATETIME(),
    completed_at datetime2(6) NULL,
    CONSTRAINT FK_pipeline_execution_group FOREIGN KEY (execution_group_id)
        REFERENCES metadata.execution_group(execution_group_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_run', N'U') IS NULL
CREATE TABLE control.source_to_bronze_run (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    source_ref nvarchar(512) NOT NULL,
    source_reader nvarchar(128) NOT NULL,
    bronze_target nvarchar(512) NOT NULL,
    read_mode nvarchar(32) NOT NULL,
    execution_spec_json nvarchar(max) NOT NULL,
    status nvarchar(32) NOT NULL,
    requires_checkpoint bit NULL,
    batch_ref nvarchar(72) NULL,
    read_plan_json nvarchar(max) NULL,
    read_plan_hash binary(32) NULL,
    checkpoint_read_version bigint NULL,
    captured_batch_hash binary(32) NULL,
    staging_path nvarchar(2048) NULL,
    staging_delta_version bigint NULL,
    next_cursor_schema_ref nvarchar(128) NULL,
    next_cursor_payload nvarchar(max) NULL,
    checkpoint_committed bit NOT NULL CONSTRAINT DF_bronze_checkpoint_committed DEFAULT (0),
    result_json nvarchar(max) NULL,
    result_payload_hash char(64) NULL,
    created_at datetime2(6) NOT NULL CONSTRAINT DF_bronze_created DEFAULT SYSUTCDATETIME(),
    claimed_at datetime2(6) NULL,
    completed_at datetime2(6) NULL,
    CONSTRAINT PK_bronze_run PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_bronze_pipeline FOREIGN KEY (pipeline_run_id)
        REFERENCES control.pipeline_run(pipeline_run_id),
    CONSTRAINT FK_bronze_source_config FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id),
    CONSTRAINT CK_bronze_execution_spec CHECK (ISJSON(execution_spec_json) = 1),
    CONSTRAINT CK_bronze_read_plan CHECK (read_plan_json IS NULL OR ISJSON(read_plan_json, OBJECT) = 1),
    CONSTRAINT CK_bronze_next_cursor CHECK (
        (next_cursor_schema_ref IS NULL AND next_cursor_payload IS NULL)
        OR (next_cursor_schema_ref IS NOT NULL AND next_cursor_payload IS NOT NULL
            AND ISJSON(next_cursor_payload, OBJECT) = 1)
    )
);
GO

-- Existing development volumes may already have the run table.
IF COL_LENGTH(N'control.source_to_bronze_run', N'staging_path') IS NULL
    ALTER TABLE control.source_to_bronze_run ADD staging_path nvarchar(2048) NULL;
IF COL_LENGTH(N'control.source_to_bronze_run', N'staging_delta_version') IS NULL
    ALTER TABLE control.source_to_bronze_run ADD staging_delta_version bigint NULL;
GO

IF OBJECT_ID(N'control.source_to_bronze_manifest', N'U') IS NULL
CREATE TABLE control.source_to_bronze_manifest (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    bronze_target nvarchar(512) NOT NULL,
    completion_state nvarchar(32) NOT NULL,
    batch_ref nvarchar(72) NOT NULL,
    delta_version bigint NULL,
    selected_rows bigint NULL,
    published_rows bigint NULL,
    rejected_rows bigint NULL,
    target_commit_ref nvarchar(1024) NULL,
    evidence_ref nvarchar(1024) NULL,
    result_json nvarchar(max) NOT NULL,
    payload_hash char(64) NOT NULL,
    recorded_at datetime2(6) NOT NULL CONSTRAINT DF_manifest_recorded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bronze_manifest PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_manifest_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_quality_result', N'U') IS NULL
CREATE TABLE control.source_to_bronze_quality_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    overall_status nvarchar(32) NOT NULL,
    evaluated_rows bigint NULL,
    accepted_rows bigint NULL,
    quarantined_rows bigint NULL,
    result_json nvarchar(max) NOT NULL,
    payload_hash char(64) NOT NULL,
    recorded_at datetime2(6) NOT NULL CONSTRAINT DF_quality_recorded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bronze_quality_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_quality_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_quality_rule_result', N'U') IS NULL
CREATE TABLE control.source_to_bronze_quality_rule_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    status nvarchar(32) NOT NULL,
    passed_rows bigint NOT NULL,
    failed_rows bigint NOT NULL,
    severity nvarchar(16) NOT NULL,
    evidence_ref nvarchar(1024) NULL,
    CONSTRAINT PK_quality_rule_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, rule_id),
    CONSTRAINT FK_quality_rule_parent FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_quality_violation_ref', N'U') IS NULL
CREATE TABLE control.source_to_bronze_quality_violation_ref (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    violation_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    violation_code nvarchar(128) NOT NULL,
    record_identity_ref nvarchar(1024) NULL,
    evidence_ref nvarchar(1024) NULL,
    CONSTRAINT PK_quality_violation PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, violation_id),
    CONSTRAINT FK_quality_violation_parent FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_reconciliation_result', N'U') IS NULL
CREATE TABLE control.source_to_bronze_reconciliation_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    status nvarchar(32) NOT NULL,
    batch_ref nvarchar(72) NOT NULL,
    passed bit NOT NULL,
    evidence_ref nvarchar(1024) NULL,
    result_json nvarchar(max) NOT NULL,
    payload_hash char(64) NOT NULL,
    recorded_at datetime2(6) NOT NULL CONSTRAINT DF_recon_recorded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bronze_reconciliation_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_recon_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_reconciliation_rule_result', N'U') IS NULL
CREATE TABLE control.source_to_bronze_reconciliation_rule_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    passed bit NOT NULL,
    expected_rows bigint NULL,
    actual_rows bigint NULL,
    detail nvarchar(1024) NULL,
    severity nvarchar(16) NOT NULL,
    CONSTRAINT PK_recon_rule_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, rule_id),
    CONSTRAINT FK_recon_rule_parent FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_reconciliation_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_checkpoint', N'U') IS NULL
CREATE TABLE control.source_to_bronze_checkpoint (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    cursor_schema_ref nvarchar(128) NOT NULL,
    cursor_payload nvarchar(max) NOT NULL,
    last_pipeline_run_id nvarchar(128) NOT NULL,
    row_version bigint NOT NULL,
    updated_at datetime2(6) NOT NULL,
    CONSTRAINT FK_checkpoint_last_execution FOREIGN KEY (last_pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT CK_checkpoint_progress CHECK (row_version > 0 AND ISJSON(cursor_payload, OBJECT) = 1)
);
GO

IF OBJECT_ID(N'control.source_to_bronze_audit_event', N'U') IS NULL
CREATE TABLE control.source_to_bronze_audit_event (
    audit_event_id bigint IDENTITY(1,1) NOT NULL PRIMARY KEY,
    pipeline_run_id nvarchar(128) NULL,
    source_to_bronze_config_id nvarchar(128) NULL,
    event_type nvarchar(128) NOT NULL,
    payload_hash char(64) NOT NULL,
    event_at datetime2(6) NOT NULL CONSTRAINT DF_audit_event_at DEFAULT SYSUTCDATETIME(),
    CONSTRAINT CK_audit_execution_identity CHECK (
        (pipeline_run_id IS NULL AND source_to_bronze_config_id IS NULL)
        OR (pipeline_run_id IS NOT NULL AND source_to_bronze_config_id IS NOT NULL)
    ),
    CONSTRAINT FK_audit_table_execution FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO
