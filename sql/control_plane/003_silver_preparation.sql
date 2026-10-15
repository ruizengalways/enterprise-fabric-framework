-- Silver execution preparation only. Apply after 001 and 002 on a clean database.
-- Business-data processing and terminal Silver execution results are not implemented yet.
IF OBJECT_ID(N'metadata.bronze_to_silver_config', N'U') IS NULL
CREATE TABLE metadata.bronze_to_silver_config (
    bronze_to_silver_config_id nvarchar(128) NOT NULL PRIMARY KEY,
    execution_group_id nvarchar(128) NOT NULL,
    dataset_id nvarchar(256) NOT NULL,
    contract_version int NOT NULL,
    bronze_relation_ref nvarchar(512) NOT NULL,
    silver_relation_ref nvarchar(512) NOT NULL,
    checkpoint_ref nvarchar(512) NOT NULL,
    load_strategy nvarchar(32) NOT NULL,
    enabled bit NOT NULL DEFAULT (1),
    CONSTRAINT FK_silver_group FOREIGN KEY (execution_group_id)
        REFERENCES metadata.execution_group(execution_group_id),
    CONSTRAINT UQ_silver_dataset_contract UNIQUE (dataset_id, contract_version),
    CONSTRAINT UQ_silver_target UNIQUE (silver_relation_ref),
    CONSTRAINT UQ_silver_checkpoint UNIQUE (checkpoint_ref),
    CONSTRAINT CK_silver_contract CHECK (contract_version > 0),
    CONSTRAINT CK_silver_strategy CHECK (load_strategy IN (N'APPEND', N'SCD1', N'SCD2', N'REPLACE')),
    CONSTRAINT CK_silver_distinct_target CHECK (bronze_relation_ref <> silver_relation_ref)
);
GO

IF OBJECT_ID(N'metadata.bronze_to_silver_dependency', N'U') IS NULL
CREATE TABLE metadata.bronze_to_silver_dependency (
    bronze_to_silver_config_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    CONSTRAINT PK_silver_dependency PRIMARY KEY
        (bronze_to_silver_config_id, source_to_bronze_config_id),
    CONSTRAINT FK_silver_dependency_config FOREIGN KEY (bronze_to_silver_config_id)
        REFERENCES metadata.bronze_to_silver_config(bronze_to_silver_config_id),
    CONSTRAINT FK_silver_dependency_bronze FOREIGN KEY (source_to_bronze_config_id)
        REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
);
GO

IF OBJECT_ID(N'control.silver_run', N'U') IS NULL
CREATE TABLE control.silver_run (
    pipeline_run_id nvarchar(128) NOT NULL,
    bronze_to_silver_config_id nvarchar(128) NOT NULL,
    status nvarchar(32) NOT NULL,
    upstream_bronze_run_id nvarchar(128) NULL,
    ignore_dependencies bit NOT NULL,
    dependency_config_ids_json nvarchar(max) NOT NULL,
    blocked_dependency_ids_json nvarchar(max) NOT NULL,
    created_at datetime2(6) NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_silver_run PRIMARY KEY (pipeline_run_id, bronze_to_silver_config_id),
    CONSTRAINT FK_silver_run_pipeline FOREIGN KEY (pipeline_run_id)
        REFERENCES control.pipeline_run(pipeline_run_id),
    CONSTRAINT FK_silver_run_config FOREIGN KEY (bronze_to_silver_config_id)
        REFERENCES metadata.bronze_to_silver_config(bronze_to_silver_config_id),
    CONSTRAINT FK_silver_run_upstream FOREIGN KEY (upstream_bronze_run_id)
        REFERENCES control.pipeline_run(pipeline_run_id),
    CONSTRAINT CK_silver_preparation_status CHECK (status IN (N'READY', N'SKIPPED')),
    CONSTRAINT CK_silver_dependency_json CHECK (ISJSON(dependency_config_ids_json)=1),
    CONSTRAINT CK_silver_blocked_json CHECK (ISJSON(blocked_dependency_ids_json)=1)
);
GO
