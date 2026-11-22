-- Model the documented 8a restriction on direct updates of a distribution column.
-- Execute in a fresh PostgreSQL test database.
CREATE TABLE rm8a_model_rows (
    tenant_id integer NOT NULL,
    row_id integer NOT NULL,
    value text NOT NULL,
    PRIMARY KEY (tenant_id, row_id)
) PARTITION BY HASH (tenant_id);
CREATE TABLE rm8a_model_rows_0 PARTITION OF rm8a_model_rows FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE rm8a_model_rows_1 PARTITION OF rm8a_model_rows FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE TABLE rm8a_model_receipts (stream_seq integer PRIMARY KEY, transaction_id text NOT NULL);

CREATE FUNCTION rm8a_block_partition_key_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN
        RAISE EXCEPTION 'Direct distribution key update requires delete and insert' USING ERRCODE='0A000';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER rm8a_partition_key_update BEFORE UPDATE ON rm8a_model_rows
    FOR EACH ROW EXECUTE FUNCTION rm8a_block_partition_key_update();

INSERT INTO rm8a_model_rows VALUES (1, 10, 'before');
INSERT INTO rm8a_model_receipts VALUES (1, 'original');

DO $$
DECLARE
    new_tenant integer;
    original_partition oid;
    moved_partition oid;
BEGIN
    SELECT tableoid INTO STRICT original_partition FROM rm8a_model_rows WHERE tenant_id=1 AND row_id=10;
    SELECT tenant INTO STRICT new_tenant FROM generate_series(2, 32) AS keys(tenant)
        WHERE satisfies_hash_partition('rm8a_model_rows'::regclass,2,0,tenant)
            <> satisfies_hash_partition('rm8a_model_rows'::regclass,2,0,1)
        ORDER BY tenant LIMIT 1;

    BEGIN
        UPDATE rm8a_model_rows SET tenant_id=new_tenant WHERE tenant_id=1 AND row_id=10;
        RAISE EXCEPTION 'The distribution-key guard was not used';
    EXCEPTION WHEN feature_not_supported THEN
        RAISE NOTICE 'PASS direct distribution-key update blocked at the original cut';
    END;

    BEGIN
        DELETE FROM rm8a_model_rows WHERE tenant_id=1 AND row_id=10;
        INSERT INTO rm8a_model_rows VALUES (new_tenant, 10, 'after');
        INSERT INTO rm8a_model_receipts VALUES (1, 'duplicate');
        RAISE EXCEPTION 'The duplicate receipt should fail';
    EXCEPTION WHEN unique_violation THEN
        IF NOT EXISTS (SELECT 1 FROM rm8a_model_rows WHERE tenant_id=1 AND row_id=10 AND value='before')
            OR EXISTS (SELECT 1 FROM rm8a_model_rows WHERE tenant_id=new_tenant AND row_id=10)
            OR (SELECT transaction_id FROM rm8a_model_receipts WHERE stream_seq=1) <> 'original' THEN
            RAISE EXCEPTION 'The failed move changed a data row or its receipt';
        END IF;
        RAISE NOTICE 'PASS distribution move rolls back when the receipt conflicts';
    END;

    DELETE FROM rm8a_model_rows WHERE tenant_id=1 AND row_id=10;
    INSERT INTO rm8a_model_rows VALUES (new_tenant, 10, 'after') RETURNING tableoid INTO STRICT moved_partition;
    IF moved_partition = original_partition THEN
        RAISE EXCEPTION 'The modeled move did not cross partitions';
    END IF;
    INSERT INTO rm8a_model_receipts VALUES (2, 'moved');
    RAISE NOTICE 'PASS delete and insert move the row between partitions together with its receipt';
END $$;

DO $$
BEGIN
    IF (SELECT count(*) FROM rm8a_model_rows WHERE row_id=10 AND value='after') <> 1
        OR (SELECT transaction_id FROM rm8a_model_receipts WHERE stream_seq=2) <> 'moved' THEN
        RAISE EXCEPTION 'Committed data or receipt is missing';
    END IF;
    RAISE NOTICE 'PASS a fresh transaction reads the committed move and its receipt';
END $$;
