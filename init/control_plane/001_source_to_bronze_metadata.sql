/* Source-to-Bronze configuration tables. Apply before 002_source_to_bronze_control.sql. */
SET XACT_ABORT ON;
GO

IF SCHEMA_ID(N'metadata') IS NULL EXEC(N'CREATE SCHEMA metadata');
GO
IF OBJECT_ID(N'metadata.execution_group', N'U') IS NULL
CREATE TABLE metadata.execution_group (
    execution_group_id nvarchar(128) NOT NULL PRIMARY KEY,
    execution_group_name nvarchar(256) NOT NULL,
    enabled bit NOT NULL CONSTRAINT DF_execution_group_enabled DEFAULT (1),
    updated_at datetime2(6) NOT NULL CONSTRAINT DF_execution_group_updated DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'metadata.source_to_bronze_config', N'U') IS NULL
CREATE TABLE metadata.source_to_bronze_config (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    source_to_bronze_config_name nvarchar(256) NOT NULL,
    execution_group_id nvarchar(128) NULL,

    source_ref nvarchar(512) NOT NULL,
    source_reader nvarchar(128) NOT NULL,
    read_mode nvarchar(32) NOT NULL,
    reader_options_json nvarchar(max) NOT NULL CONSTRAINT DF_stb_reader_options DEFAULT (N'{}'),

    bronze_target nvarchar(512) NOT NULL,
    bronze_writer nvarchar(128) NOT NULL,

    enabled bit NOT NULL CONSTRAINT DF_stb_enabled DEFAULT (1),
    updated_at datetime2(6) NOT NULL CONSTRAINT DF_stb_updated DEFAULT SYSUTCDATETIME(),

    CONSTRAINT FK_stb_execution_group FOREIGN KEY (execution_group_id)
        REFERENCES metadata.execution_group(execution_group_id),
    CONSTRAINT CK_stb_reader_options CHECK (ISJSON(reader_options_json, OBJECT) = 1)
);
GO

IF OBJECT_ID(N'metadata.source_to_bronze_schema_policy', N'U') IS NULL
CREATE TABLE metadata.source_to_bronze_schema_policy (
    source_to_bronze_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    schema_ref nvarchar(256) NOT NULL,
    schema_mode nvarchar(32) NOT NULL,
    schema_columns_json nvarchar(max) NOT NULL,
    CONSTRAINT FK_bronze_policy_config FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id),
    CONSTRAINT CK_bronze_schema_mode CHECK (
        schema_mode IN (N'STRICT', N'ADDITIVE_NULLABLE')
    ),
    CONSTRAINT CK_bronze_schema_json CHECK (ISJSON(schema_columns_json) = 1)
);
GO

IF OBJECT_ID(N'metadata.source_to_bronze_dq_rule', N'U') IS NULL
CREATE TABLE metadata.source_to_bronze_dq_rule (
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

IF OBJECT_ID(N'metadata.source_to_bronze_reconciliation_rule', N'U') IS NULL
CREATE TABLE metadata.source_to_bronze_reconciliation_rule (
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
