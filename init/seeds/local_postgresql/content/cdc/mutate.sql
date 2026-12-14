-- Apply the same scenario to both tables in one transaction. Each write targets a different row.
WITH updated AS (
    UPDATE public.customer
    SET status = CASE status WHEN 'active' THEN 'paused' ELSE 'active' END,
        updated_at = clock_timestamp()
    WHERE customer_id = 1
    RETURNING customer_id
), inserted AS (
    INSERT INTO public.customer (status) VALUES ('new')
    RETURNING customer_id
), deleted AS (
    DELETE FROM public.customer
    WHERE customer_id = (SELECT min(customer_id) FROM public.customer WHERE customer_id > 1)
    RETURNING customer_id
), soft_updated AS (
    UPDATE public.customer_soft_delete
    SET status = CASE status WHEN 'active' THEN 'paused' ELSE 'active' END,
        updated_at = clock_timestamp()
    WHERE customer_id = 1
    RETURNING customer_id
), soft_inserted AS (
    INSERT INTO public.customer_soft_delete (status) VALUES ('new')
    RETURNING customer_id
), soft_deleted AS (
    UPDATE public.customer_soft_delete
    SET is_deleted = true, updated_at = clock_timestamp()
    WHERE customer_id = (
        SELECT min(customer_id) FROM public.customer_soft_delete
        WHERE customer_id > 1 AND NOT is_deleted
    )
    RETURNING customer_id
)
SELECT 'customer' AS table_name,
       (SELECT customer_id FROM updated) AS updated_id,
       (SELECT customer_id FROM inserted) AS inserted_id,
       (SELECT customer_id FROM deleted) AS deleted_id
UNION ALL
SELECT 'customer_soft_delete',
       (SELECT customer_id FROM soft_updated),
       (SELECT customer_id FROM soft_inserted),
       (SELECT customer_id FROM soft_deleted);
