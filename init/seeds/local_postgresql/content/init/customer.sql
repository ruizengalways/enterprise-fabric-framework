CREATE TABLE public.customer (
    customer_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO public.customer (status) VALUES ('active'), ('new');

-- Retain full old row images in this fixture so updates and deletes are visible in WAL.
ALTER TABLE public.customer REPLICA IDENTITY FULL;
SELECT pg_create_logical_replication_slot('customer_cdc', 'test_decoding');
