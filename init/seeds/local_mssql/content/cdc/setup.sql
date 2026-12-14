SET XACT_ABORT ON;
SET NOCOUNT ON;

DECLARE @lock_result int;
EXEC @lock_result = sys.sp_getapplock
    @Resource = N'local_mssql_cdc_setup', @LockMode = N'Exclusive', @LockOwner = N'Session';
IF @lock_result < 0
    THROW 50001, 'Could not lock local MSSQL CDC setup.', 1;

-- The database engine can accept connections before Agent can create CDC jobs.
DECLARE @agent_deadline datetime2(6) = DATEADD(second, 60, SYSUTCDATETIME());
WHILE NOT EXISTS (
    SELECT 1 FROM sys.dm_server_services
    WHERE servicename LIKE N'SQL Server Agent (%' AND status = 4
)
BEGIN
    IF SYSUTCDATETIME() >= @agent_deadline
        THROW 50003, 'SQL Server Agent did not start. Check MSSQL_AGENT_ENABLED.', 1;
    WAITFOR DELAY '00:00:01';
END;

IF DB_ID(N'local_mssql_cdc') IS NULL
    EXEC(N'CREATE DATABASE local_mssql_cdc');

-- On restart, master can accept connections while the fixture database is recovering.
-- Probe in a nested batch so a transient USE failure can be caught before switching.
DECLARE @database_deadline datetime2(6) = DATEADD(second, 60, SYSUTCDATETIME());
WHILE 1 = 1
BEGIN
    BEGIN TRY
        EXEC(N'USE local_mssql_cdc');
        BREAK;
    END TRY
    BEGIN CATCH
        IF ERROR_NUMBER() NOT IN (904, 927) OR SYSUTCDATETIME() >= @database_deadline
            THROW;
        WAITFOR DELAY '00:00:01';
    END CATCH;
END;
GO

USE local_mssql_cdc;
GO

IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()) = 0
    EXEC sys.sp_cdc_enable_db;
GO

BEGIN TRANSACTION;

IF OBJECT_ID(N'dbo.customer', N'U') IS NULL
    CREATE TABLE dbo.customer (
        customer_id bigint NOT NULL PRIMARY KEY,
        status varchar(16) NOT NULL,
        created_at datetimeoffset(6) NOT NULL,
        updated_at datetimeoffset(6) NOT NULL
    );

IF OBJECT_ID(N'dbo.customer_soft_delete', N'U') IS NULL
    CREATE TABLE dbo.customer_soft_delete (
        customer_id bigint NOT NULL PRIMARY KEY,
        status varchar(16) NOT NULL,
        created_at datetimeoffset(6) NOT NULL,
        updated_at datetimeoffset(6) NOT NULL,
        is_deleted bit NOT NULL
    );

COMMIT TRANSACTION;
GO

DECLARE @job_deadline datetime2(6) = DATEADD(second, 30, SYSUTCDATETIME());
WHILE (SELECT is_tracked_by_cdc FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.customer')) = 0
BEGIN
    BEGIN TRY
        EXEC sys.sp_cdc_enable_table
            @source_schema = N'dbo', @source_name = N'customer', @role_name = NULL,
            @supports_net_changes = 0;
    END TRY
    BEGIN CATCH
        -- Agent may report running while its job scheduler is still starting.
        IF ERROR_NUMBER() <> 22832 OR ERROR_MESSAGE() NOT LIKE N'%14258%'
            OR SYSUTCDATETIME() >= @job_deadline
            THROW;
        WAITFOR DELAY '00:00:01';
    END CATCH;
END;
GO

BEGIN TRANSACTION;

IF NOT EXISTS (SELECT 1 FROM dbo.customer WHERE customer_id = 1)
BEGIN
    DECLARE @created_at datetimeoffset(6) = TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00');
    INSERT dbo.customer (customer_id, status, created_at, updated_at)
    VALUES (1, 'active', @created_at, @created_at), (2, 'new', @created_at, @created_at);

    INSERT dbo.customer_soft_delete (customer_id, status, created_at, updated_at, is_deleted)
    SELECT customer_id, status, created_at, updated_at, 0 FROM dbo.customer;
END;

COMMIT TRANSACTION;
