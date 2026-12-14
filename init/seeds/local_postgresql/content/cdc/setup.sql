-- Keep table setup and slot creation safe to repeat on an existing volume.
SELECT pg_advisory_lock(hashtext('source_fixture.public.customer'));

DO $$
BEGIN
    IF to_regclass('public.customer') IS NULL THEN
        CREATE TABLE public.customer (
            customer_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            status text NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        INSERT INTO public.customer (status) VALUES ('active'), ('new');
    END IF;

    -- Retain full old row images so updates and deletes are visible in WAL.
    IF (SELECT relreplident FROM pg_class WHERE oid = 'public.customer'::regclass) <> 'f' THEN
        ALTER TABLE public.customer REPLICA IDENTITY FULL;
    END IF;
END;
$$;

-- Logical decoding needs a new transaction after the table writes.
SELECT pg_create_logical_replication_slot('customer_cdc', 'test_decoding')
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'customer_cdc');

SELECT pg_advisory_unlock(hashtext('source_fixture.public.customer'));

-- Apply on both fresh and existing fixture databases.
DO $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('source_fixture.public.customer_soft_delete'));
    IF to_regclass('public.customer_soft_delete') IS NULL THEN
        CREATE TABLE public.customer_soft_delete (
            customer_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            status text NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            is_deleted boolean NOT NULL DEFAULT false
        );

        INSERT INTO public.customer_soft_delete (status) VALUES ('active'), ('new');
    END IF;
END;
$$;
