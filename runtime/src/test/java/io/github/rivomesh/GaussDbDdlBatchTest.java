package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

final class GaussDbDdlBatchTest {
    private static final List<String> SQL = List.of(
            "ALTER TABLE  ai_gateway.tokenhub_provider ADD COLUMN provider_code_lower pg_catalog.\"varchar\"(50)",
            "ALTER TABLE  ai_gateway.tokenhub_provider ALTER COLUMN provider_code_lower SET NOT NULL",
            "CREATE  UNIQUE INDEX  uk_provider_code_lower ON ai_gateway.tokenhub_provider USING ubtree (provider_code_lower) WITH (storage_type=USTORE)",
            "ALTER TABLE  ai_gateway.tokenhub_provider DROP CONSTRAINT  uk_provider_code ",
            "COMMENT ON COLUMN ai_gateway.tokenhub_provider.provider_code_lower IS 'comment with ''quoted'' text'");

    @Test void reviewsTheNativeFiveStatementCommit() throws Exception {
        var commit = GaussDbDdlBatch.firstDdl(frames(SQL),0x10,20);
        assertEquals(0x30,commit.lsn());
        var change = GaussDbDdlBatch.parse(commit);
        assertEquals("ai_gateway",change.schema());
        assertEquals("tokenhub_provider",change.table());
        assertEquals("provider_code",change.baseColumn());
        assertEquals("provider_code_lower",change.column());
        assertEquals(50,change.width());
        assertEquals("uk_provider_code_lower",change.index());
        assertEquals("uk_provider_code",change.formerConstraint());
        assertEquals("comment with 'quoted' text",change.comment());
    }

    @Test void acceptsOnlyTheApprovedDurableDdlThenContinuesToTheNextTransaction() throws Exception {
        var ddl = frames(SQL);
        var persisted = new ArrayList<Long>();
        var advanced = new ArrayList<Long>();
        var original = assertThrows(GaussDbSqlDecoding.DdlBlocked.class, () ->
                GaussDbSqlDecoding.apply(ddl,0x10,0x10,20,true,
                        txn -> persisted.add(txn.commitLsn()),lsn -> {advanced.add(lsn);return lsn;}));
        assertTrue(persisted.isEmpty());
        assertTrue(advanced.isEmpty());

        assertThrows(GaussDbSqlDecoding.DdlBlocked.class, () ->
                GaussDbSqlDecoding.apply(ddl,0x10,0x30,20,true,"0".repeat(64),
                        txn -> fail("unexpected transaction"),lsn -> fail("unapproved acknowledgement")));
        var replay = new ArrayList<>(ddl);
        replay.add(new GaussDbSqlDecoding.Frame("0/31","7","BEGIN 7"));
        replay.add(new GaussDbSqlDecoding.Frame("0/40","7","COMMIT 7"));
        assertEquals(0x40,GaussDbSqlDecoding.apply(replay,0x10,0x30,20,true,original.commit().digest(),
                txn -> persisted.add(txn.commitLsn()),lsn -> {advanced.add(lsn);return lsn;}));
        assertEquals(List.of(0x40L),persisted);
        assertEquals(List.of(0x30L,0x40L),advanced);
    }

    @Test void rejectsMixedTransactionsAndChangesToAnotherRelation() throws Exception {
        var mixed = new ArrayList<>(frames(SQL));
        mixed.add(2,new GaussDbSqlDecoding.Frame("0/22","5",Codec.encode(Map.of(
                "table_name","ai_gateway.tokenhub_provider","op_type","UPDATE",
                "columns_name",List.of(),"columns_type",List.of(),"columns_val",List.of(),
                "old_keys_name",List.of(),"old_keys_type",List.of(),"old_keys_val",List.of()))));
        assertEquals("GAUSSDB_DDL_BATCH_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(mixed,0x10,20))).getMessage());
        var changed = new ArrayList<>(SQL);
        changed.set(3,"ALTER TABLE other_schema.tokenhub_provider DROP CONSTRAINT uk_provider_code");
        assertEquals("GAUSSDB_DDL_BATCH_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(frames(changed),0x10,20))).getMessage());
    }

    @Test void recognizesDocumentedObjectsInBothDdlFormats() throws Exception {
        Map<String,GaussDbLogicalDdl.Kind> cases = Map.ofEntries(
                Map.entry("CREATE TABLE a.b (c INT)",GaussDbLogicalDdl.Kind.TABLE),
                Map.entry("ALTER TABLE \"a\".\"b\" ADD PARTITION p",GaussDbLogicalDdl.Kind.PARTITION),
                Map.entry("ALTER TABLE a.b DROP SUBPARTITION p",GaussDbLogicalDdl.Kind.SUBPARTITION),
                Map.entry("CREATE UNIQUE INDEX idx ON a.b (c)",GaussDbLogicalDdl.Kind.INDEX),
                Map.entry("CREATE OR REPLACE FUNCTION a.f()",GaussDbLogicalDdl.Kind.FUNCTION),
                Map.entry("DROP PROCEDURE a.p",GaussDbLogicalDdl.Kind.PROCEDURE),
                Map.entry("ALTER TRIGGER t",GaussDbLogicalDdl.Kind.TRIGGER),
                Map.entry("CREATE SEQUENCE a.s",GaussDbLogicalDdl.Kind.SEQUENCE),
                Map.entry("ALTER VIEW a.v",GaussDbLogicalDdl.Kind.VIEW),
                Map.entry("REFRESH INCREMENTAL MATERIALIZED VIEW a.v",GaussDbLogicalDdl.Kind.MATERIALIZED_VIEW),
                Map.entry("CREATE PACKAGE a.p",GaussDbLogicalDdl.Kind.PACKAGE),
                Map.entry("DROP SCHEMA a",GaussDbLogicalDdl.Kind.SCHEMA),
                Map.entry("COMMENT ON COLUMN a.b.c IS NULL",GaussDbLogicalDdl.Kind.COLUMN),
                Map.entry("TRUNCATE a.b",GaussDbLogicalDdl.Kind.TABLE),
                Map.entry("ALTER DATABASE d",GaussDbLogicalDdl.Kind.DATABASE));
        for (var entry : cases.entrySet()) {
            var frame = Codec.JSON.valueToTree(Map.of("TDDL",entry.getKey()));
            assertEquals(entry.getValue(),GaussDbLogicalDdl.identify(frame).kind(),entry.getKey());
        }
        var json = Codec.JSON.valueToTree(Map.of("JDDL",Map.of(
                "fmt","CREATE %{persistence}s TABLE %{if_not_exists}s %{identity}D %{table_elements}s")));
        var statement = GaussDbLogicalDdl.identify(json);
        assertEquals(GaussDbLogicalDdl.Format.JDDL,statement.format());
        assertEquals(GaussDbLogicalDdl.Kind.TABLE,statement.kind());
        assertThrows(java.io.IOException.class,() -> GaussDbLogicalDdl.identify(
                Codec.JSON.valueToTree(Map.of("JDDL",Map.of("fmt","DROP TABLE t"),"table_name","t"))));
    }

    @Test void admitsBoundedNullableAdditionsAndRejectsUnverifiedExpressions() throws Exception {
        var varchar = GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(
                frames(List.of("ALTER TABLE app.orders ADD COLUMN tag pg_catalog.\"varchar\"(20)")),0x10,20));
        assertTrue(varchar.nullableAddition());
        assertEquals(20,varchar.width());
        var scalar = GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(
                frames(List.of("ALTER TABLE app.orders ADD COLUMN seen pg_catalog.bool")),0x10,20));
        assertEquals("bool",scalar.nullableType());
        assertNull(scalar.index());
        assertThrows(IllegalStateException.class,() -> GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(
                frames(List.of("ALTER TABLE app.orders ADD COLUMN seen bool DEFAULT FALSE")),0x10,20)));
        assertFalse(Codec.encode(GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(frames(SQL),0x10,20)))
                .contains("nullableType"));
    }

    @Test void acknowledgesExcludedCommentsOnlyAfterTheCompanionCheck() throws Exception {
        var comments = frames(List.of("COMMENT ON TABLE app.notes IS 'note'",
                "COMMENT ON COLUMN app.notes.title IS 'title'"));
        var observed = new ArrayList<Long>();
        var selected = Map.of("app",List.of("orders"));
        var boundary = GaussDbDdlBatch.firstDdl(comments,0x10,20);
        assertTrue(GaussDbDdlBatch.outsideCaptureScope(boundary,selected));
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(boundary,Map.of("app",List.of("notes"))));
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(
                new GaussDbSqlDecoding.DdlCommit(boundary.xid(),boundary.lsn(),boundary.frames(),true),selected));
        assertThrows(GaussDbSqlDecoding.DdlBlocked.class,() -> GaussDbSqlDecoding.apply(comments,0x10,0x10,20,true,null,
                (cut,ddl) -> false,txn -> fail("persisted without proof"),lsn -> fail("acknowledged without proof")));
        assertEquals(0x30,GaussDbSqlDecoding.apply(comments,0x10,0x10,20,true,null,
                (cut,ddl) -> cut == 0x10 && GaussDbDdlBatch.outsideCaptureScope(ddl,selected),
                txn -> { assertTrue(txn.changes().isEmpty()); observed.add(txn.commitLsn()); },
                lsn -> { assertEquals(List.of(0x30L),observed); return lsn; }));
    }

    private static List<GaussDbSqlDecoding.Frame> frames(List<String> ddl) {
        var frames = new ArrayList<GaussDbSqlDecoding.Frame>();
        frames.add(new GaussDbSqlDecoding.Frame("0/20","5","BEGIN 5"));
        for(int i=0;i<ddl.size();i++)
            frames.add(new GaussDbSqlDecoding.Frame("0/"+Integer.toHexString(0x20+i),"5",
                    Codec.encode(Map.of("TDDL",ddl.get(i)))));
        frames.add(new GaussDbSqlDecoding.Frame("0/30","5","COMMIT 5"));
        return frames;
    }
}
