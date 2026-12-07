SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRANSACTION;

-- Serialize fixture mutations on the permanent customer before choosing IDs or timestamps.
DECLARE @anchor_id bigint;
SELECT @anchor_id = customer_id
FROM dbo.customer WITH (UPDLOCK, HOLDLOCK)
WHERE customer_id = 1;
IF @anchor_id IS NULL
    THROW 50002, 'Seed the local MSSQL CDC fixture first.', 1;

DECLARE @changed_at datetimeoffset(6) = TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00');
DECLARE @deleted_id bigint = (SELECT MIN(customer_id) FROM dbo.customer WHERE customer_id > 1);
DECLARE @inserted_id bigint = (SELECT MAX(customer_id) + 1 FROM dbo.customer_soft_delete);

UPDATE dbo.customer
SET status = CASE status WHEN 'active' THEN 'paused' ELSE 'active' END,
    updated_at = @changed_at
WHERE customer_id = @anchor_id;

UPDATE soft
SET status = hard.status,
    updated_at = hard.updated_at
FROM dbo.customer_soft_delete AS soft
JOIN dbo.customer AS hard ON hard.customer_id = soft.customer_id
WHERE soft.customer_id = @anchor_id;

INSERT dbo.customer (customer_id, status, created_at, updated_at)
VALUES (@inserted_id, 'new', @changed_at, @changed_at);

INSERT dbo.customer_soft_delete (customer_id, status, created_at, updated_at, is_deleted)
VALUES (@inserted_id, 'new', @changed_at, @changed_at, 0);

DELETE dbo.customer WHERE customer_id = @deleted_id;

UPDATE dbo.customer_soft_delete
SET is_deleted = 1, updated_at = @changed_at
WHERE customer_id = @deleted_id;

COMMIT TRANSACTION;

SELECT @changed_at AS changed_at_utc, @anchor_id AS updated_customer_id,
       @inserted_id AS inserted_customer_id, @deleted_id AS deleted_customer_id;
