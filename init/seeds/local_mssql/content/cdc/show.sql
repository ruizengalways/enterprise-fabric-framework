SET NOCOUNT ON;

PRINT 'dbo.customer (hard delete)';
SELECT customer_id, status, CONVERT(varchar(26), SWITCHOFFSET(updated_at, '+00:00'), 121) AS updated_at_utc
FROM dbo.customer
ORDER BY customer_id;

PRINT 'dbo.customer_soft_delete';
SELECT customer_id, status, is_deleted,
       CONVERT(varchar(26), SWITCHOFFSET(updated_at, '+00:00'), 121) AS updated_at_utc
FROM dbo.customer_soft_delete
ORDER BY customer_id;
