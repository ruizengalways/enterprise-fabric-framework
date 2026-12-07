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
