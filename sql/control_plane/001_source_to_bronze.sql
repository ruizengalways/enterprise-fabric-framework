/* Current Source-to-Bronze control-plane schema. Run with an identity allowed to create objects. */
SET XACT_ABORT ON;
GO

IF SCHEMA_ID(N'metadata') IS NULL EXEC(N'CREATE SCHEMA metadata');
GO
IF SCHEMA_ID(N'control') IS NULL EXEC(N'CREATE SCHEMA control');
GO

IF OBJECT_ID(N'metadata.execution_group', N'U') IS NULL
CREATE TABLE metadata.execution_group (
    execution_group_id nvarchar(128) NOT NULL PRIMARY KEY,
    group_name nvarchar(256) NOT NULL,
    enabled bit NOT NULL CONSTRAINT DF_execution_group_enabled DEFAULT (1),
    updated_at datetime2(6) NOT NULL CONSTRAINT DF_execution_group_updated DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'metadata.source_to_bronze_config', N'U') IS NULL
CREATE TABLE metadata.source_to_bronze_config (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    execution_group_id nvarchar(128) NULL,
    dataset_id nvarchar(256) NOT NULL,
    contract_version int NOT NULL,
    source_reader_name nvarchar(128) NOT NULL,
    bronze_writer_ref nvarchar(128) NOT NULL,
    source_object_ref nvarchar(512) NOT NULL,
    bronze_relation_ref nvarchar(512) NOT NULL,
    capture_mode nvarchar(32) NOT NULL,
    capture_method_ref nvarchar(128) NOT NULL,
    enabled bit NOT NULL CONSTRAINT DF_stb_enabled DEFAULT (1),
    updated_at datetime2(6) NOT NULL CONSTRAINT DF_stb_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_stb_execution_group FOREIGN KEY (execution_group_id)
        REFERENCES metadata.execution_group(execution_group_id),
    CONSTRAINT UQ_stb_dataset_contract UNIQUE (dataset_id, contract_version),
    CONSTRAINT CK_stb_capture CHECK (capture_mode IN (N'FULL', N'WATERMARK'))
);
GO

IF OBJECT_ID(N'metadata.bronze_policy', N'U') IS NULL
CREATE TABLE metadata.bronze_policy (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    bronze_representation nvarchar(32) NOT NULL,
    schema_ref nvarchar(256) NOT NULL,
    schema_mode nvarchar(32) NOT NULL,
    schema_columns_json nvarchar(max) NOT NULL,
    watermark_column nvarchar(256) NULL,
    watermark_initial_value nvarchar(64) NULL,
    watermark_lookback_seconds int NOT NULL CONSTRAINT DF_bronze_lookback DEFAULT (0),
    CONSTRAINT CK_bronze_lookback CHECK (watermark_lookback_seconds >= 0),
    CONSTRAINT FK_bronze_policy_config FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id),
    CONSTRAINT CK_bronze_representation CHECK (
        bronze_representation IN (N'EVENT_LOG', N'SNAPSHOT')
    ),
    CONSTRAINT CK_bronze_schema_mode CHECK (
        schema_mode IN (N'STRICT', N'ADDITIVE_NULLABLE')
    ),
    CONSTRAINT CK_bronze_schema_json CHECK (ISJSON(schema_columns_json) = 1)
);
GO

IF OBJECT_ID(N'metadata.bronze_dq_rule', N'U') IS NULL
CREATE TABLE metadata.bronze_dq_rule (
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    rule_order int NOT NULL,
    capability_ref nvarchar(128) NOT NULL,
    column_names_json nvarchar(max) NOT NULL,
    severity nvarchar(16) NOT NULL,
    failure_action nvarchar(16) NOT NULL,
    enabled bit NOT NULL CONSTRAINT DF_bronze_dq_enabled DEFAULT (1),
    CONSTRAINT PK_bronze_dq_rule PRIMARY KEY (source_to_bronze_config_id, rule_id),
    CONSTRAINT FK_bronze_dq_config FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id),
    CONSTRAINT CK_bronze_dq_json CHECK (ISJSON(column_names_json) = 1),
    CONSTRAINT CK_bronze_dq_action CHECK (failure_action IN (N'FAIL', N'REPORT'))
);
GO

IF OBJECT_ID(N'metadata.bronze_reconciliation_rule', N'U') IS NULL
CREATE TABLE metadata.bronze_reconciliation_rule (
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    rule_order int NOT NULL,
    capability_ref nvarchar(128) NOT NULL,
    severity nvarchar(16) NOT NULL,
    failure_action nvarchar(16) NOT NULL,
    enabled bit NOT NULL CONSTRAINT DF_bronze_recon_enabled DEFAULT (1),
    CONSTRAINT PK_bronze_recon_rule PRIMARY KEY (source_to_bronze_config_id, rule_id),
    CONSTRAINT FK_bronze_recon_config FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id),
    CONSTRAINT CK_bronze_recon_action CHECK (failure_action IN (N'FAIL', N'REPORT'))
);
GO

IF OBJECT_ID(N'control.pipeline_run', N'U') IS NULL
CREATE TABLE control.pipeline_run (
    pipeline_run_id nvarchar(128) NOT NULL PRIMARY KEY,
    execution_group_id nvarchar(128) NULL,
    status nvarchar(32) NOT NULL,
    config_source nvarchar(32) NOT NULL CONSTRAINT DF_pipeline_config_source DEFAULT (N'control_table'),
    configuration_snapshot_json nvarchar(max) NULL,
    result_json nvarchar(max) NULL,
    result_payload_hash char(64) NULL,
    created_at datetime2(6) NOT NULL CONSTRAINT DF_pipeline_created DEFAULT SYSUTCDATETIME(),
    completed_at datetime2(6) NULL,
    CONSTRAINT CK_pipeline_config_source CHECK (config_source IN (N'control_table', N'inline')),
    CONSTRAINT FK_pipeline_execution_group FOREIGN KEY (execution_group_id)
        REFERENCES metadata.execution_group(execution_group_id)
);
GO

IF OBJECT_ID(N'control.bronze_run', N'U') IS NULL
CREATE TABLE control.bronze_run (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    source_object_ref nvarchar(512) NOT NULL,
    source_reader_name nvarchar(128) NOT NULL,
    bronze_relation_ref nvarchar(512) NOT NULL,
    capture_mode nvarchar(32) NOT NULL,
    capture_method_ref nvarchar(128) NOT NULL,
    execution_spec_json nvarchar(max) NOT NULL,
    status nvarchar(32) NOT NULL,
    worker_id nvarchar(256) NULL,
    source_boundary_json nvarchar(max) NULL,
    source_boundary_payload_hash char(64) NULL,
    source_boundary_cursor_row_version bigint NULL,
    result_json nvarchar(max) NULL,
    result_payload_hash char(64) NULL,
    cursor_lease_enabled bit NOT NULL CONSTRAINT DF_bronze_cursor_lease DEFAULT (1),
    cursor_completed bit NOT NULL CONSTRAINT DF_bronze_cursor_completed DEFAULT (0),
    created_at datetime2(6) NOT NULL CONSTRAINT DF_bronze_created DEFAULT SYSUTCDATETIME(),
    completed_at datetime2(6) NULL,
    CONSTRAINT PK_bronze_run PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_bronze_pipeline FOREIGN KEY (pipeline_run_id)
        REFERENCES control.pipeline_run(pipeline_run_id),
    CONSTRAINT CK_bronze_execution_spec CHECK (ISJSON(execution_spec_json) = 1),
    CONSTRAINT CK_bronze_capture_mode CHECK (capture_mode IN (N'FULL', N'WATERMARK'))
);
GO

IF OBJECT_ID(N'control.bronze_manifest', N'U') IS NULL
CREATE TABLE control.bronze_manifest (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    bronze_relation_ref nvarchar(512) NOT NULL,
    completion_state nvarchar(32) NOT NULL,
    source_boundary_ref nvarchar(512) NOT NULL,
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
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.bronze_run_attempt', N'U') IS NULL
CREATE TABLE control.bronze_run_attempt (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    worker_id nvarchar(256) NOT NULL,
    status nvarchar(32) NOT NULL,
    result_json nvarchar(max) NULL,
    result_payload_hash char(64) NULL,
    claimed_at datetime2(6) NOT NULL,
    completed_at datetime2(6) NULL,
    CONSTRAINT PK_bronze_run_attempt PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, worker_id),
    CONSTRAINT FK_bronze_attempt_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.pipeline_run_attempt', N'U') IS NULL
CREATE TABLE control.pipeline_run_attempt (
    pipeline_run_id nvarchar(128) NOT NULL,
    worker_id nvarchar(256) NOT NULL,
    status nvarchar(32) NOT NULL,
    result_json nvarchar(max) NOT NULL,
    result_payload_hash char(64) NOT NULL,
    completed_at datetime2(6) NOT NULL,
    CONSTRAINT PK_pipeline_run_attempt PRIMARY KEY (pipeline_run_id, worker_id),
    CONSTRAINT FK_pipeline_attempt_run FOREIGN KEY (pipeline_run_id)
        REFERENCES control.pipeline_run(pipeline_run_id)
);
GO

IF OBJECT_ID(N'control.bronze_quality_result', N'U') IS NULL
CREATE TABLE control.bronze_quality_result (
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
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.bronze_quality_rule_result', N'U') IS NULL
CREATE TABLE control.bronze_quality_rule_result (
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
        REFERENCES control.bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.bronze_quality_violation_ref', N'U') IS NULL
CREATE TABLE control.bronze_quality_violation_ref (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    violation_id nvarchar(128) NOT NULL,
    rule_id nvarchar(128) NOT NULL,
    violation_code nvarchar(128) NOT NULL,
    record_identity_ref nvarchar(1024) NULL,
    evidence_ref nvarchar(1024) NULL,
    CONSTRAINT PK_quality_violation PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, violation_id),
    CONSTRAINT FK_quality_violation_parent FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.bronze_reconciliation_result', N'U') IS NULL
CREATE TABLE control.bronze_reconciliation_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    status nvarchar(32) NOT NULL,
    passed bit NOT NULL,
    evidence_ref nvarchar(1024) NULL,
    result_json nvarchar(max) NOT NULL,
    payload_hash char(64) NOT NULL,
    recorded_at datetime2(6) NOT NULL CONSTRAINT DF_recon_recorded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bronze_reconciliation_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_recon_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.bronze_reconciliation_rule_result', N'U') IS NULL
CREATE TABLE control.bronze_reconciliation_rule_result (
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
        REFERENCES control.bronze_reconciliation_result(pipeline_run_id, source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.source_cursor', N'U') IS NULL
CREATE TABLE control.source_cursor (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    cursor_schema_ref nvarchar(256) NOT NULL,
    cursor_payload nvarchar(max) NOT NULL,
    last_pipeline_run_id nvarchar(128) NOT NULL,
    row_version bigint NOT NULL,
    updated_at datetime2(6) NOT NULL,
    CONSTRAINT FK_cursor_last_execution FOREIGN KEY (last_pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT CK_cursor_json CHECK (ISJSON(cursor_payload) = 1)
);
GO

IF OBJECT_ID(N'control.lease', N'U') IS NULL
CREATE TABLE control.lease (
    resource_key nvarchar(512) NOT NULL PRIMARY KEY,
    lease_id nvarchar(128) NOT NULL,
    owner_run_id nvarchar(128) NOT NULL,
    owner_id nvarchar(256) NOT NULL,
    fencing_token bigint NOT NULL,
    expires_at datetime2(6) NOT NULL,
    updated_at datetime2(6) NOT NULL
);
GO

IF OBJECT_ID(N'control.audit_event', N'U') IS NULL
CREATE TABLE control.audit_event (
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
        REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
);
GO
