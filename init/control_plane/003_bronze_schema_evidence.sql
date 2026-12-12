/* Bronze schema-validation evidence. Apply after 002_source_to_bronze_control.sql. */
IF OBJECT_ID(N'control.source_to_bronze_schema_result', N'U') IS NULL
CREATE TABLE control.source_to_bronze_schema_result (
    pipeline_run_id nvarchar(128) NOT NULL,
    source_to_bronze_config_id nvarchar(128) NOT NULL,
    schema_ref nvarchar(256) NOT NULL,
    status nvarchar(32) NOT NULL,
    actual_columns_json nvarchar(max) NOT NULL,
    detail nvarchar(1024) NULL,
    result_json nvarchar(max) NOT NULL,
    payload_hash char(64) NOT NULL,
    recorded_at datetime2(6) NOT NULL CONSTRAINT DF_schema_recorded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bronze_schema_result PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT FK_schema_run FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
        REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id),
    CONSTRAINT CK_schema_result_status CHECK (status IN (N'PASSED', N'FAILED')),
    CONSTRAINT CK_schema_result_json CHECK (ISJSON(result_json) = 1),
    CONSTRAINT CK_schema_actual_columns_json CHECK (ISJSON(actual_columns_json) = 1)
);
GO
