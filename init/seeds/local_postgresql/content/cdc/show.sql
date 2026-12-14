\echo public.customer (hard delete)
SELECT customer_id, status, updated_at AT TIME ZONE 'UTC' AS updated_at_utc
FROM public.customer
ORDER BY customer_id;

\echo public.customer_soft_delete
SELECT customer_id, status, is_deleted, updated_at AT TIME ZONE 'UTC' AS updated_at_utc
FROM public.customer_soft_delete
ORDER BY customer_id;
