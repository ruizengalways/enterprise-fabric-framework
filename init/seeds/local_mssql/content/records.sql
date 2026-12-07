SET XACT_ABORT ON;
BEGIN TRANSACTION;

IF OBJECT_ID(N'dbo.local_mssql_records', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.local_mssql_records (record_id int NULL, modified_at datetime2(6) NULL);
    INSERT dbo.local_mssql_records (record_id, modified_at)
    VALUES (1, DATEADD(day, -1, SYSUTCDATETIME())), (2, DATEADD(day, 1, SYSUTCDATETIME()));
END;

COMMIT TRANSACTION;
