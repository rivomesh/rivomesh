package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

final class GaussDbDdlBatchTest {
    private static final List<String> SQL = List.of(
            "ALTER TABLE  demo_gateway.demo_provider ADD COLUMN provider_code_lower pg_catalog.\"varchar\"(50)",
            "ALTER TABLE  demo_gateway.demo_provider ALTER COLUMN provider_code_lower SET NOT NULL",
            "CREATE  UNIQUE INDEX  uk_provider_code_lower ON demo_gateway.demo_provider USING ubtree (provider_code_lower) WITH (storage_type=USTORE)",
            "ALTER TABLE  demo_gateway.demo_provider DROP CONSTRAINT  uk_provider_code ",
            "COMMENT ON COLUMN demo_gateway.demo_provider.provider_code_lower IS 'comment with ''quoted'' text'");

    @Test void replaysMultipleColumnNotesOncePerRelation() throws Exception {
        var orders=schema("orders");
        var details=schema("details");
        addVarchar(orders,"code",64);
        addVarchar(orders,"kind",64);
        addVarchar(details,"code",64);
        var statements=List.of("COMMENT ON COLUMN app.orders.code IS 'code'",
                "COMMENT ON COLUMN app.orders.kind IS 'it''s a type'",
                "COMMENT ON COLUMN app.orders.id IS NULL",
                "COMMENT ON COLUMN app.details.code IS 'detail'",
                "COMMENT ON COLUMN app.details.id IS 'id'");
        var commit=GaussDbDdlBatch.firstDdl(frames(statements),0x10,20);
        var changes=GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(2,changes.size());
        var last=changes.getLast();
        assertEquals(last,Codec.decode(Codec.encode(last),GaussDbDdlBatch.Change.class));
        assertEquals(List.of(new GaussDbDdlBatch.ColumnNote("kind","it's a type"),
                new GaussDbDdlBatch.ColumnNote("id",null)),last.action().additionalNotes());
        var batch=GaussDbDdlBatch.historicalTransitions(changes,List.of(orders,details));
        for (var member:batch) assertEquals(member.before().version+1,member.after().version);
        for (String duplicate:statements) {
            var invalid=new ArrayList<>(statements);
            invalid.add(duplicate);
            assertTrue(GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(invalid),0x10,20),Map.of()).isEmpty());
        }
    }

    @Test void preservesIntegerWidthDefaultAndCommentAtHistoricalBoundary() throws Exception {
        var scope=Map.of("app",List.of("orders"));
        var tables=List.of(schema("orders"));
        var prefix="ALTER TABLE  app.orders ADD COLUMN provider_scope pg_catalog.";
        var comment="COMMENT ON COLUMN app.orders.provider_scope IS 'scope'";
        for (var entry:Map.of("int4","23","int2","21","int8","20").entrySet()) {
            var commit=GaussDbDdlBatch.firstDdl(frames(List.of(prefix+entry.getKey()+" NOT NULL DEFAULT 0",comment)),0x10,20);
            var changes=GaussDbDdlBatch.historicalChanges(commit,scope,tables);
            assertEquals(1,changes.size());
            var change=Codec.decode(Codec.encode(changes.getFirst()),GaussDbDdlBatch.Change.class);
            assertEquals("scope",change.comment());
            assertEquals(0L,change.defaultInteger());
            assertFalse(change.nullableAddition());
            var after=GaussDbDdlBatch.historicalTransitions(List.of(change),tables).getFirst().after();
            assertEquals(entry.getValue(),after.properties.get("pg.oid.provider_scope"));
            assertFalse(after.columns.getLast().nullable);
        }
        for (var invalid:List.of("int2 DEFAULT -32769 NOT NULL","int4 NOT NULL DEFAULT 2147483648",
                "int4 NOT NULL DEFAULT -2147483649","int4 NOT NULL DEFAULT random()","int4 NOT NULL DEFAULT 0, DROP COLUMN id")) {
            var commit=GaussDbDdlBatch.firstDdl(frames(List.of(prefix+invalid,comment)),0x10,20);
            assertTrue(GaussDbDdlBatch.historicalChanges(commit,scope,tables).isEmpty(),invalid);
        }
    }

    @Test void requiresBothCheckedTablesAndCommentsAtOneBoundary() throws Exception {
        var sql=List.of("ALTER TABLE app.orders ADD COLUMN state pg_catalog.int2 NOT NULL DEFAULT 0",
                "COMMENT ON COLUMN app.orders.state IS 'status'",
                "ALTER TABLE app.orders ADD CONSTRAINT ck_orders CHECK ((state OPERATOR(pg_catalog.=) ANY (ARRAY[0, 1])))",
                "ALTER TABLE app.details ADD CONSTRAINT ck_details CHECK ((state OPERATOR(pg_catalog.=) ANY (ARRAY[0, 1])))",
                "COMMENT ON COLUMN app.details.state IS 'state'");
        var second=schema("details");
        var state=new TableSchema.Column();
        state.name="state";
        state.type=TableSchema.Type.INT64;
        second.columns.add(state);
        var tables=List.of(schema("orders"),second);
        var commit=GaussDbDdlBatch.firstDdl(frames(sql),0x10,20);
        var scope=Map.of("app",List.of("orders","details"));
        var changes=GaussDbDdlBatch.historicalChanges(commit,scope,tables);
        assertEquals(2,changes.size());
        assertTrue(GaussDbDdlBatch.allowedInterval(true,false,changes));
        assertFalse(GaussDbDdlBatch.allowedInterval(false,false,changes));
        var batch=GaussDbDdlBatch.historicalTransitions(changes,tables);
        assertEquals("21",batch.getFirst().after().properties.get("pg.oid.state"));
        assertEquals(0L,changes.getFirst().defaultInteger());
        assertEquals("ck_details",changes.getLast().binaryConstraint());
        assertEquals(changes.getFirst(),Codec.decode(Codec.encode(changes.getFirst()),GaussDbDdlBatch.Change.class));
        for (String wrong:List.of("0, 2","1, 0","0, 1, 2")) {
            var invalid=new ArrayList<>(sql);
            invalid.set(3,sql.get(3).replace("0, 1",wrong));
            assertTrue(GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(invalid),0x10,20),scope,tables).isEmpty());
        }
    }

    @Test void reviewsOnlyTheExactFilteredIndexAndColumnBundle() throws Exception {
        var add="ALTER TABLE app.orders ADD COLUMN tenant_no pg_catalog.\"nvarchar2\"(64)";
        var note="COMMENT ON COLUMN app.orders.tenant_no IS 'tenant'";
        var index="CREATE   INDEX idx_tenant ON app.orders USING btree (tenant_no, id) WHERE (id OPERATOR(pg_catalog.=) 0)";
        var commit=GaussDbDdlBatch.firstDdl(frames(List.of(add,note,index)),0x10,20);
        var scope=Map.of("app",List.of("orders"));
        var tables=List.of(schema("orders"));
        var changes=GaussDbDdlBatch.historicalChanges(commit,scope,tables);
        assertEquals(1,changes.size());
        assertTrue(GaussDbDdlBatch.allowedInterval(true,false,changes));
        assertFalse(GaussDbDdlBatch.allowedInterval(false,false,changes));
        var change=changes.getFirst();
        assertEquals(change,Codec.decode(Codec.encode(change),GaussDbDdlBatch.Change.class));
        var after=GaussDbDdlBatch.historicalTransitions(changes,tables).getFirst().after();
        assertEquals("id = 0",after.indexes.getLast().expression);
        for (var invalid:List.of(index+" OR true",index.replace(" 0)"," 1)"),index.replace("orders","other"),
                index.replace("INDEX","UNIQUE INDEX"),index.replace("tenant_no, id","id, tenant_no"))) {
            var bad=GaussDbDdlBatch.firstDdl(frames(List.of(add,note,invalid)),0x10,20);
            assertTrue(GaussDbDdlBatch.historicalChanges(bad,scope,tables).isEmpty(),invalid);
        }
    }

    @Test void reviewsTheNativeFiveStatementCommit() throws Exception {
        var commit = GaussDbDdlBatch.firstDdl(frames(SQL),0x10,20);
        assertEquals(0x30,commit.lsn());
        var change = GaussDbDdlBatch.parse(commit);
        assertEquals("demo_gateway",change.schema());
        assertEquals("demo_provider",change.table());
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
        var failure = new PipelineFailure(PipelineFailure.Phase.DDL,original);
        assertFalse(PipelineEngine.canRetry(failure,PipelineFailure.Phase.DDL,true));
        assertEquals("GAUSSDB_DDL_REQUIRES_PLAN",PipelineEngine.sourceErrorCode(failure));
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
                "table_name","demo_gateway.demo_provider","op_type","UPDATE",
                "columns_name",List.of(),"columns_type",List.of(),"columns_val",List.of(),
                "old_keys_name",List.of(),"old_keys_type",List.of(),"old_keys_val",List.of()))));
        assertEquals("GAUSSDB_DDL_BATCH_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.parse(GaussDbDdlBatch.firstDdl(mixed,0x10,20))).getMessage());
        var changed = new ArrayList<>(SQL);
        changed.set(3,"ALTER TABLE other_schema.demo_provider DROP CONSTRAINT uk_provider_code");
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

    @Test void compoundDropRenameRequiresOneRelationAndExactCommentTarget() throws Exception {
        var sql = List.of("ALTER TABLE  app.orders DROP COLUMN  year ",
                "ALTER TABLE   app.orders RENAME COLUMN annual_limit TO total_limit",
                "COMMENT ON TABLE app.orders IS 'table'", "COMMENT ON COLUMN app.orders.total_limit IS 'total'");
        var changes = GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(sql),0x10,20),Map.of());
        assertEquals(1,changes.size());
        var change = changes.getFirst();
        assertEquals(change,Codec.decode(Codec.encode(change),GaussDbDdlBatch.Change.class));
        assertEquals("total",change.dropRename().columnComment());
        assertTrue(GaussDbDdlBatch.allowedInterval(true,false,changes));
        assertFalse(GaussDbDdlBatch.allowedInterval(false,false,changes));
        assertFalse(GaussDbDdlBatch.allowedInterval(false,true,changes));
        var old = schema("orders");
        addVarchar(old,"year",4);
        addVarchar(old,"annual_limit",20);
        var after = GaussDbDdlBatch.historicalTransitions(changes,List.of(old)).getFirst().after();
        assertEquals(old.version+1,after.version);
        assertEquals(List.of("id","total_limit"),after.columns.stream().map(c->c.name).toList());
        for (String invalid : List.of("app.orders.year","app.other.total_limit")) {
            var bad = new java.util.ArrayList<>(sql);
            bad.set(3,"COMMENT ON COLUMN "+invalid+" IS 'bad'");
            assertTrue(GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(bad),0x10,20),Map.of()).isEmpty());
        }
    }

    @Test void admitsFullyCommentedMultiTableAddsAfterIntervalProof() throws Exception {
        var scope = Map.of("app", List.of("orders","items"));
        String alter = "ALTER TABLE  app.orders ADD COLUMN a pg_catalog.\"varchar\"(255), ADD COLUMN b pg_catalog.int4, "
                + "ADD COLUMN c varchar(128), ADD COLUMN d varchar(16)";
        var statements = List.of(alter, "COMMENT ON COLUMN app.orders.a IS 'a,b'",
                "COMMENT ON COLUMN app.orders.b IS 'b'", "COMMENT ON COLUMN app.orders.c IS 'c'",
                "COMMENT ON COLUMN app.orders.d IS 'd'", "ALTER TABLE app.items ADD COLUMN e varchar(16)",
                "COMMENT ON COLUMN app.items.e IS 'e'");
        var commit = GaussDbDdlBatch.firstDdl(frames(statements),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,scope);
        assertTrue(GaussDbDdlBatch.allowedInterval(true,false,changes));
        assertTrue(GaussDbDdlBatch.allowedInterval(false,false,changes));
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(commit,scope));
        assertEquals(2,GaussDbDdlBatch.historicalTransitions(changes,List.of(schema("orders"),schema("items"))).size());
        var orders = changes.stream().filter(c -> c.table().equals("orders")).findFirst().orElseThrow();
        assertEquals(List.of("a","b","c","d"),orders.additions().stream().map(GaussDbDdlBatch.Addition::column).toList());
        assertEquals("a,b",orders.comment());
        for (String bad : List.of(alter+",",alter+", DROP COLUMN id",alter+" DEFAULT 0",
                alter.replace("COLUMN b","COLUMN a"),alter+"; ALTER TABLE app.items ADD COLUMN f int4")) {
            var input = new ArrayList<>(statements);
            input.set(0,bad);
            assertTrue(GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(input),0x10,20),scope).isEmpty());
        }
        var partial = GaussDbDdlBatch.firstDdl(frames(statements.subList(0,6)),0x10,20);
        assertFalse(GaussDbDdlBatch.allowedInterval(true,false,GaussDbDdlBatch.historicalChanges(partial,scope)));
    }

    @Test @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named="RIVOMESH_MT27_TEST_PORT",matches="[0-9]+")
    void verifiesFilteredIndexOnPostgresWithinTheColumnTransaction() throws Exception {
        var ddl=PostgresqlTargetSchemaChanges.INSTANCE;
        var table=new io.github.rivomesh.api.JdbcTargetMaintenance.Relation("public","filtered_orders");
        var index=new io.github.rivomesh.api.JdbcTargetSchemaChanges.ZeroFilteredIndex(
                "idx_tenant",List.of("tenant_no","code"),"deleted");
        var url="jdbc:postgresql://127.0.0.1:"+System.getenv("RIVOMESH_MT27_TEST_PORT")+"/reporting";
        try (var db=java.sql.DriverManager.getConnection(url,"writer",System.getenv("RIVOMESH_MT27_TEST_PASSWORD"));
             var sql=db.createStatement()) {
            db.setAutoCommit(false);
            var commit=GaussDbDdlBatch.firstDdl(frames(List.of(
                    "ALTER TABLE app.orders ADD COLUMN provider_scope pg_catalog.int4 NOT NULL DEFAULT 0",
                    "COMMENT ON COLUMN app.orders.provider_scope IS 'scope'")),0x10,20);
            var addition=GaussDbDdlBatch.historicalChanges(commit,Map.of("app",List.of("orders"))).getFirst();
            sql.execute("CREATE TABLE public.filtered_orders(id bigint primary key)");
            sql.execute("INSERT INTO public.filtered_orders VALUES (1),(2)");
            var keys=GaussDbDdlBatch.rows(db,"public.filtered_orders","id",addition,false);
            ddl.addColumn(db,table,new io.github.rivomesh.api.JdbcTargetSchemaChanges.AddedColumn(
                    addition.column(),"integer",addition.defaultInteger(),null,addition.comment(),true));
            ddl.verifyColumnAddition(db,table,addition.column(),false,"scope",0L,"changed");
            assertEquals(keys,GaussDbDdlBatch.rows(db,"public.filtered_orders","id",addition,true));
            sql.execute("UPDATE public.filtered_orders SET provider_scope=1 WHERE id=1");
            assertThrows(IllegalStateException.class,()->GaussDbDdlBatch.rows(db,"public.filtered_orders","id",addition,true));
            db.rollback();
            var checked=new GaussDbDdlBatch.Change("app","orders",null,"state",0,null,null,"state",null,
                    0L,null,null,null,null,null,null,null,"ck_state");
            sql.execute("CREATE TEMP TABLE batch_orders(id bigint primary key)");
            sql.execute("INSERT INTO batch_orders SELECT generate_series(-1,451403)");
            var before=GaussDbDdlBatch.rows(db,"batch_orders","id",checked,false);
            assertEquals(451405,before.count());
            sql.execute("ALTER TABLE batch_orders ADD COLUMN state bigint NOT NULL DEFAULT 0");
            assertEquals(before,GaussDbDdlBatch.rows(db,"batch_orders","id",checked,true));
            sql.execute("UPDATE batch_orders SET state=1 WHERE id=451403");
            assertThrows(IllegalStateException.class,()->GaussDbDdlBatch.rows(db,"batch_orders","id",checked,true));
            sql.execute("UPDATE batch_orders SET state=0,id=451404 WHERE id=451403");
            assertNotEquals(before,GaussDbDdlBatch.rows(db,"batch_orders","id",checked,true));
            db.rollback();
            for (String type:List.of("smallint","int","bigint","numeric")) {
                sql.execute("CREATE TABLE public.filtered_orders(code text, deleted "+type+")");
                ddl.verifyZeroFilteredIndex(db,table,index,false,"conflict");
                var cut=db.setSavepoint();
                sql.execute("ALTER TABLE public.filtered_orders ADD COLUMN tenant_no varchar(64)");
                ddl.createZeroFilteredIndex(db,table,index);
                ddl.verifyZeroFilteredIndex(db,table,index,true,"changed");
                assertThrows(IllegalStateException.class,()->ddl.verifyZeroFilteredIndex(db,table,index,false,"conflict"));
                sql.execute("DROP INDEX public.idx_tenant");
                sql.execute("CREATE INDEX idx_tenant ON public.filtered_orders(tenant_no,code)");
                assertThrows(IllegalStateException.class,()->ddl.verifyZeroFilteredIndex(db,table,index,true,"wrong"));
                if (!type.equals("numeric")) {
                    ddl.verifyBinaryCheck(db,table,"ck_deleted","deleted",false,"conflict");
                    ddl.createBinaryCheck(db,table,"ck_deleted","deleted");
                    ddl.verifyBinaryCheck(db,table,"ck_deleted","deleted",true,"invalid");
                    assertThrows(IllegalStateException.class,()->ddl.verifyBinaryCheck(db,table,"ck_deleted","code",true,"changed"));
                    assertThrows(java.sql.SQLException.class,()->sql.execute("INSERT INTO public.filtered_orders(deleted) VALUES(2)"));
                }
                db.rollback(cut);
                ddl.verifyZeroFilteredIndex(db,table,index,false,"conflict");
                db.rollback();
            }
        }
    }

    @Test void reviewsOnlyOneCommentedNullableJsonbAdditionAcrossDifferentCnXids() throws Exception {
        String add = "ALTER TABLE  app.orders ADD COLUMN doc pg_catalog.jsonb";
        String note = "COMMENT ON COLUMN app.orders.doc IS 'document'";
        var scope = Map.of("app",List.of("orders"));
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(add,note)),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,scope);
        assertFalse(GaussDbDdlBatch.outsideCaptureScope(commit,scope));
        assertTrue(GaussDbDdlBatch.allowedInterval(true,false,changes));
        assertTrue(GaussDbDdlBatch.allowedInterval(false,false,changes));
        var before = schema("orders");
        var after = GaussDbDdlBatch.historicalTransitions(changes,List.of(before)).getFirst().after();
        assertEquals("3802",after.properties.get("pg.oid.doc"));
        assertEquals("-1",after.properties.get("pg.modifier.doc"));
        assertEquals(TableSchema.Type.JSON,after.columns.get(after.column("doc")).type);
        assertTrue(after.columns.get(after.column("doc")).nullable);
        assertEquals("document",changes.getFirst().comment());
        for (var invalid : List.of(List.of(add),List.of(add+" NOT NULL",note),List.of(add+" DEFAULT NULL",note),
                List.of(add,note.replace(".doc",".other")),List.of(add,note,add.replace(" doc "," other ")),
                List.of(add.replace("jsonb","text"),note))) {
            var batch = GaussDbDdlBatch.firstDdl(frames(invalid),0x10,20);
            assertFalse(GaussDbDdlBatch.allowedInterval(true,false,GaussDbDdlBatch.historicalChanges(batch,scope)));
        }
    }

    @Test void addsThreeTypedColumnsAndTheirCommentsInOneTableVersion() throws Exception {
        String add = "ALTER TABLE  app.orders ADD COLUMN ";
        String comment = "COMMENT ON COLUMN app.orders.";
        var statements = List.of(add+"period_key pg_catalog.\"nvarchar2\"(20)",
                add+"credits pg_catalog.\"numeric\"(18,6)",add+"alert_time TIMESTAMP",
                comment+"alert_time IS 'time'",comment+"credits IS 'credits'",comment+"period_key IS 'period'");
        var commit = GaussDbDdlBatch.firstDdl(frames(statements),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(1,changes.size());
        var change = changes.getFirst();
        assertEquals(change,Codec.decode(Codec.encode(change),GaussDbDdlBatch.Change.class));
        assertEquals(List.of("period","credits","time"),change.additions().stream()
                .map(GaussDbDdlBatch.Addition::comment).toList());
        var before = schema("orders");
        var after = GaussDbDdlBatch.historicalTransitions(changes,List.of(before)).getFirst().after();
        assertEquals(before.version+1,after.version);
        assertEquals(4,after.columns.size());
        assertEquals("GAUSSDB_VARCHAR_CHARACTER_LENGTH",after.columns.get(1).sourceType);
        assertEquals("24",after.properties.get("pg.modifier.period_key"));
        assertEquals("1179658",after.properties.get("pg.modifier.credits"));
        assertEquals("1114",after.properties.get("pg.oid.alert_time"));
        assertTrue(after.columns.stream().skip(1).allMatch(c -> c.nullable));
        for (String bad : List.of(statements.getFirst(),add+"extra numeric(4,5)",comment+"other IS 'bad'")) {
            var invalid = GaussDbDdlBatch.firstDdl(frames(List.of(statements.getFirst(),bad)),0x10,20);
            assertTrue(GaussDbDdlBatch.historicalChanges(invalid,Map.of()).isEmpty());
        }
    }

    @Test void derivesTheTwoTableConstantDefaultBatchAtTheJournalCut() throws Exception {
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(
                "ALTER TABLE app.providers ADD COLUMN config_version pg_catalog.int8 NOT NULL DEFAULT 1",
                "ALTER TABLE app.routes ADD COLUMN config_version bigint DEFAULT 1 NOT NULL",
                "COMMENT ON COLUMN app.providers.config_version IS 'version with ''quotes'''",
                "COMMENT ON COLUMN app.routes.config_version IS 'version'")),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(List.of("providers","routes"),changes.stream().map(GaussDbDdlBatch.Change::table).toList());
        assertEquals("version with 'quotes'",changes.getFirst().comment());
        var old = List.of(schema("providers"),schema("routes"));
        var transition = GaussDbDdlBatch.historicalTransitions(changes,old);
        for (var entry : transition) {
            var before = entry.before();
            var after = entry.after();
            assertEquals(1L,entry.change().defaultInteger());
            assertEquals(1,before.columns.size());
            assertEquals(before.version+1, after.version);
            assertEquals("config_version",after.columns.getLast().name);
            assertEquals(TableSchema.Type.INT64,after.columns.getLast().type);
            assertFalse(after.columns.getLast().nullable);
            assertEquals("20",after.properties.get("pg.oid.config_version"));
        }
        assertEquals(changes.getFirst(),Codec.decode(Codec.encode(changes.getFirst()),GaussDbDdlBatch.Change.class));
    }

    @Test void doesNotPartiallyApplyUnknownStatementsOrMismatchedComments() throws Exception {
        String add = "ALTER TABLE app.orders ADD COLUMN config_version bigint NOT NULL DEFAULT 1";
        for (var batch : List.of(List.of(add, "DROP TABLE app.other CASCADE"),
                List.of(add, "COMMENT ON COLUMN app.orders.wrong_column IS 'bad'"),
                List.of(add, add),
                List.of("ALTER TABLE app.orders ADD COLUMN config_version bigint NOT NULL DEFAULT nextval('seq')"),
                List.of("ALTER TABLE app.orders ADD COLUMN config_version bigint NOT NULL DEFAULT 9223372036854775808"))) {
            assertTrue(GaussDbDdlBatch.historicalChanges(GaussDbDdlBatch.firstDdl(frames(batch),0x10,20),Map.of()).isEmpty());
        }
    }

    @Test void derivesTwoDroppedColumnsFromTheOriginalCommit() throws Exception {
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(
                "ALTER TABLE  app.providers DROP COLUMN IF EXISTS config_version ",
                "ALTER TABLE ONLY \"app\".\"routes\" DROP COLUMN \"config_version\" RESTRICT")),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(List.of("providers","routes"),changes.stream().map(GaussDbDdlBatch.Change::table).toList());
        var before = List.of(schema("providers"),schema("routes"));
        for (var table : before) {
            addVarchar(table,"config_version",50);
            addVarchar(table,"kept",100);
        }
        for (var entry : GaussDbDdlBatch.historicalTransitions(changes,before)) {
            assertTrue(entry.change().columnRemoval());
            assertEquals(entry.change(),Codec.decode(Codec.encode(entry.change()),GaussDbDdlBatch.Change.class));
            assertEquals(List.of("id","config_version","kept"),entry.before().columns.stream().map(c -> c.name).toList());
            assertEquals(List.of("id","kept"),entry.after().columns.stream().map(c -> c.name).toList());
            assertEquals(entry.before().version+1,entry.after().version);
            assertFalse(entry.after().properties.containsKey("pg.oid.config_version"));
            assertFalse(entry.after().properties.containsKey("pg.modifier.config_version"));
            assertEquals("104",entry.after().properties.get("pg.modifier.kept"));
        }
    }

    @Test void refusesCascadingDropsAndDropsOfIndexedOrIdentityColumns() throws Exception {
        String drop = "ALTER TABLE app.orders DROP COLUMN version";
        for (String unsupported : List.of(drop+" CASCADE",drop+", DROP COLUMN id")) {
            var commit = GaussDbDdlBatch.firstDdl(frames(List.of(unsupported)),0x10,20);
            assertTrue(GaussDbDdlBatch.historicalChanges(commit,Map.of()).isEmpty());
        }
        var changes = GaussDbDdlBatch.historicalChanges(
                GaussDbDdlBatch.firstDdl(frames(List.of(drop)),0x10,20),Map.of());
        var before = schema("orders");
        addVarchar(before,"version",50);
        before.identityKey.add("version");
        assertEquals("GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.historicalTransitions(changes,List.of(before))).getMessage());
        before.identityKey.clear();
        var index = new TableSchema.Index();
        index.name = "by_version";
        index.columns.add("version");
        before.indexes.add(index);
        assertEquals("GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.historicalTransitions(changes,List.of(before))).getMessage());
    }

    @Test void derivesAnIntegerDefaultChangeFromTheRetainedStatementAndSchema() throws Exception {
        var before = schema("api_keys");
        before.properties.put("pg.oid.id","23");
        for (String action : List.of("SET DEFAULT +10","SET DEFAULT -2147483648","DROP DEFAULT")) {
            var commit = GaussDbDdlBatch.firstDdl(frames(List.of("ALTER TABLE app.api_keys ALTER COLUMN id "+action)),0x10,20);
            var change = GaussDbDdlBatch.historicalChanges(commit,Map.of()).getFirst();
            String expected = action.startsWith("DROP") ? null : Long.toString(Long.parseLong(action.split(" ")[2]));
            assertEquals(expected,change.columnDefault().integerValue());
            assertEquals(change,Codec.decode(Codec.encode(change),GaussDbDdlBatch.Change.class));
            var after = GaussDbDdlBatch.historicalTransitions(List.of(change),List.of(before)).getFirst().after();
            assertEquals(before.version+1,after.version);
            assertEquals(Codec.encode(before.columns),Codec.encode(after.columns));
        }

        var large = GaussDbDdlBatch.firstDdl(frames(List.of("ALTER TABLE app.api_keys ALTER COLUMN id SET DEFAULT 2147483648")),0x10,20);
        assertEquals("GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED",assertThrows(IllegalStateException.class,() ->
                GaussDbDdlBatch.historicalTransitions(GaussDbDdlBatch.historicalChanges(large,Map.of()),List.of(before))).getMessage());
        var expression = GaussDbDdlBatch.firstDdl(frames(List.of("ALTER TABLE app.api_keys ALTER COLUMN id SET DEFAULT 1+2")),0x10,20);
        assertTrue(GaussDbDdlBatch.historicalChanges(expression,Map.of()).isEmpty());
    }

    @Test void widensTwoDistinctColumnsInOneRelationVersion() throws Exception {
        String sql = "ALTER TABLE app.orders ALTER COLUMN code SET DATA TYPE pg_catalog.\"varchar\"(1500) USING (code)::character varying(1500)";
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(sql,sql.replace("code","remark"))),0x10,20);
        var evidence = GaussDbLogicalDdl.observe(commit);
        assertEquals("T1.C1 VARCHAR(1500)",evidence.examples().getFirst().shape());
        assertEquals("T1.C2 VARCHAR(1500)",evidence.examples().getLast().shape());
        assertFalse(Codec.encode(evidence).contains("remark"));
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(1,changes.size());
        assertEquals(changes.getFirst(),Codec.decode(Codec.encode(changes.getFirst()),GaussDbDdlBatch.Change.class));
        var before = schema("orders");
        addVarchar(before,"code",50);
        addVarchar(before,"remark",100);
        var after = GaussDbDdlBatch.historicalTransitions(changes,List.of(before)).getFirst().after();
        assertEquals(before.version+1,after.version);
        assertEquals(1500,after.columns.get(after.column("code")).length);
        assertEquals(1500,after.columns.get(after.column("remark")).length);
        assertEquals(100,before.columns.getLast().length);
        var duplicate = GaussDbDdlBatch.firstDdl(frames(List.of(sql,sql)),0x10,20);
        assertTrue(GaussDbDdlBatch.historicalChanges(duplicate,Map.of()).isEmpty());
    }

    @Test void widensVarcharWithItsColumnCommentAndIgnoresOnlyExcludedTableComments() throws Exception {
        String widen = "ALTER TABLE app.orders ALTER COLUMN code SET DATA TYPE pg_catalog.\"varchar\"(100) "
                + "USING (code)::character varying(100)";
        String excluded = "COMMENT ON TABLE app.notes IS 'outside this task'";
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(widen,excluded,
                "COMMENT ON COLUMN app.orders.code IS 'code with ''quotes'''")),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of("app",List.of("orders")));
        assertEquals(1,changes.size());
        assertTrue(changes.getFirst().varcharTypeChange());
        assertEquals("code with 'quotes'",changes.getFirst().comment());

        var before = schema("orders");
        addVarchar(before,"code",50);
        var after = GaussDbDdlBatch.historicalTransitions(changes,List.of(before)).getFirst().after();
        assertEquals(50,before.columns.getLast().length);
        assertEquals(100,after.columns.getLast().length);
        assertEquals("104",after.properties.get("pg.modifier.code"));
        assertEquals(before.version+1,after.version);
        assertEquals(2,GaussDbDdlBatch.historicalChanges(commit,Map.of("app",List.of("orders","notes"))).size());
        assertEquals(2,GaussDbDdlBatch.historicalChanges(commit,Map.of()).size());
        var otherColumn = GaussDbDdlBatch.firstDdl(frames(List.of(widen.replace("(code)","(other)"))),0x10,20);
        assertTrue(GaussDbDdlBatch.historicalChanges(otherColumn,Map.of()).isEmpty());
        before.columns.getLast().length=120;
        before.properties.put("pg.modifier.code","124");
        assertEquals("GAUSSDB_DDL_VARCHAR_WIDENING_UNSUPPORTED",assertThrows(IllegalStateException.class,
                () -> GaussDbDdlBatch.historicalTransitions(changes,List.of(before))).getMessage());
    }

    @Test void pairsSevenNativeFramesWithoutLosingTheCommentOrChangingThePriorShape() throws Exception {
        var sql = List.of(
                "CREATE   INDEX  idx_code ON app.provider USING ubtree (code) WITH (storage_type=USTORE)",
                "DROP INDEX app.uk_code RESTRICT",
                "CREATE INDEX idx_model ON app.model (code)",
                "ALTER TABLE  app.model DROP CONSTRAINT  uk_model ",
                "CREATE INDEX idx_route ON app.route (code)",
                "ALTER TABLE app.route DROP CONSTRAINT uk_route",
                "COMMENT ON COLUMN app.provider.code IS 'it''s changed'");
        var history = List.of(schema("provider"),schema("model"),schema("route"));
        history.forEach(table -> addVarchar(table,"code",100));
        var commit = GaussDbDdlBatch.firstDdl(frames(sql),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of(),history);
        assertEquals(3,changes.size());
        var provider = changes.stream().filter(c -> c.table().equals("provider")).findFirst().orElseThrow();
        assertEquals(GaussDbDdlBatch.ActionKind.INDEX_REPLACE,provider.action().kind());
        assertEquals("uk_code",provider.action().replacement());
        assertEquals("it's changed",provider.comment());
        assertNull(GaussDbDdlBatch.targetIndex(provider).renameTo());
        for (var member : GaussDbDdlBatch.historicalTransitions(changes,history)) {
            assertTrue(member.before().indexes.isEmpty());
            assertFalse(member.after().indexes.getFirst().unique);
            assertEquals(member.before().version+1,member.after().version);
        }
        var foreign = GaussDbDdlBatch.firstDdl(frames(List.of(sql.getFirst(),"DROP INDEX other.uk_code")),0x10,20);
        assertThrows(IllegalStateException.class,() -> GaussDbDdlBatch.historicalChanges(foreign,Map.of(),history));
    }

    @Test void plansTrackedIndexLifecycleFromTheRetainedTableVersions() throws Exception {
        var table = schema("orders");
        addVarchar(table,"code",100);
        table = after("CREATE INDEX \"code_idx\" ON \"app\".\"orders\" USING ubtree (\"code\") WITH (storage_type=USTORE)",table);
        assertEquals(List.of("code"),table.indexes.getFirst().columns);
        assertEquals("code_idx",table.indexes.getFirst().name);
        table = after("ALTER INDEX app.code_idx RENAME TO idx_code",table);
        assertEquals("idx_code",table.indexes.getFirst().name);
        table = after("REINDEX INDEX app.idx_code",table);
        assertEquals("idx_code",table.indexes.getFirst().name);
        table = after("DROP INDEX IF EXISTS app.idx_code RESTRICT",table);
        assertTrue(table.indexes.isEmpty());
        var untracked = table;
        assertEquals("GAUSSDB_DDL_INDEX_NOT_TRACKED",assertThrows(IllegalStateException.class,
                () -> after("DROP INDEX app.idx_code",untracked)).getMessage());
    }

    @Test void derivesNullableAndRenameChangesAndPreservesTheShapeForTableActions() throws Exception {
        var table = after("ALTER TABLE app.orders ADD COLUMN note pg_catalog.\"varchar\"(100)",schema("orders"));
        assertTrue(table.columns.getLast().nullable);
        assertEquals("104",table.properties.get("pg.modifier.note"));
        table = after("ALTER TABLE ONLY \"app\".\"orders\" RENAME COLUMN \"note\" TO \"label\"",table);
        assertEquals("label",table.columns.getLast().name);
        assertFalse(table.properties.containsKey("pg.oid.note"));
        assertEquals("1043",table.properties.get("pg.oid.label"));
        table = after("ALTER TABLE app.orders ALTER COLUMN label SET NOT NULL",table);
        assertFalse(table.columns.getLast().nullable);
        table = after("ALTER TABLE app.orders ALTER COLUMN label DROP NOT NULL",table);
        assertTrue(table.columns.getLast().nullable);

        for (String ddl : List.of("COMMENT ON TABLE app.orders IS 'note'", "COMMENT ON COLUMN app.orders.label IS NULL",
                "TRUNCATE TABLE ONLY app.orders CONTINUE IDENTITY RESTRICT")) {
            var after = after(ddl,table);
            assertEquals(Codec.encode(table.columns),Codec.encode(after.columns));
            assertEquals(table.version+1,after.version);
        }
        var plain = table;
        assertThrows(IllegalStateException.class, () -> after("TRUNCATE app.orders CASCADE",plain));
        assertThrows(IllegalStateException.class, () -> after("ALTER TABLE app.orders RENAME COLUMN id TO new_id",plain));
    }

    @Test void preservesHistoryAcrossTableRenameAndDropAndRequiresABaselineForCreate() throws Exception {
        var table = schema("orders");
        String rename = "ALTER TABLE app.orders RENAME TO new_orders";
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(rename)),0x10,20);
        assertEquals("app.new_orders,app.orders",GaussDbLogicalDdl.includeRenameTargets("app.orders",commit));
        var renamed = after(rename,table);
        assertEquals(table.id,renamed.id);
        assertEquals("new_orders",renamed.name);
        assertEquals("orders",renamed.properties.get(GaussDbDdlBatch.ORIGINAL_TABLE));
        assertEquals("orders",renamed.properties.get(GaussDbDdlBatch.PREVIOUS_TABLE));
        var dropped = after("DROP TABLE IF EXISTS app.new_orders RESTRICT",renamed);
        assertEquals(renamed.id,dropped.id);
        assertEquals(renamed.version+1,dropped.version);
        assertTrue(GaussDbDdlBatch.droppedTable(dropped));
        assertEquals("GAUSSDB_DDL_TABLE_CREATE_BASELINE_REQUIRED",assertThrows(IllegalStateException.class,
                () -> after("CREATE TABLE app.new_orders (id bigint)",dropped)).getMessage());
    }

    private static TableSchema after(String ddl, TableSchema table) throws Exception {
        var commit = GaussDbDdlBatch.firstDdl(frames(List.of(ddl)),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of(),List.of(table));
        if (changes.isEmpty()) throw new IllegalStateException("UNSUPPORTED_TEST_STATEMENT");
        return GaussDbDdlBatch.historicalTransitions(changes,List.of(table)).getFirst().after();
    }

    @Test void acceptsSameWidthGaussVarcharChangesWithIdentityUsingAndColumnComments() throws Exception {
        var statements = List.of(
                "ALTER TABLE app.tokenhub_route ALTER COLUMN route_code SET DATA TYPE pg_catalog.\"varchar\"(100) USING route_code",
                "ALTER TABLE app.tokenhub_route_price ALTER COLUMN route_code SET DATA TYPE pg_catalog.\"varchar\"(100) USING route_code",
                "ALTER TABLE app.tokenhub_operation_log ALTER COLUMN biz_code SET DATA TYPE pg_catalog.\"varchar\"(100) USING biz_code",
                "COMMENT ON COLUMN app.tokenhub_route.route_code IS 'route code'",
                "COMMENT ON COLUMN app.tokenhub_route_price.route_code IS 'price route code'",
                "COMMENT ON COLUMN app.tokenhub_operation_log.biz_code IS 'business code'");
        var route = schema("tokenhub_route");
        var price = schema("tokenhub_route_price");
        var log = schema("tokenhub_operation_log");
        addVarchar(route,"route_code",100);
        addVarchar(price,"route_code",100);
        addVarchar(log,"biz_code",100);

        var commit = GaussDbDdlBatch.firstDdl(frames(statements),0x10,20);
        var changes = GaussDbDdlBatch.historicalChanges(commit,Map.of());
        assertEquals(List.of("business code","route code","price route code"),
                changes.stream().map(GaussDbDdlBatch.Change::comment).toList());
        for (var transition : GaussDbDdlBatch.historicalTransitions(changes,List.of(route,price,log))) {
            assertTrue(transition.change().varcharTypeChange());
            assertEquals(transition.before().version+1, transition.after().version);
            assertEquals(Codec.encode(transition.before().columns),Codec.encode(transition.after().columns));
            assertEquals(transition.before().properties,transition.after().properties);
        }
    }

    @Test void requiresIdentityUsingForNativeVarcharChanges() throws Exception {
        String alter = "ALTER TABLE app.orders ALTER COLUMN code TYPE varchar(100) USING ";
        for (String identity : List.of("code","(code)","(code)::character varying(100)")) {
            var commit = GaussDbDdlBatch.firstDdl(frames(List.of(alter+identity)),0x10,20);
            assertEquals("code",GaussDbDdlBatch.historicalChanges(commit,Map.of()).getFirst().column());
        }
        for (String expression : List.of("other","(other)","lower(code)","(code)::varchar(99)","code || 'x'")) {
            var commit = GaussDbDdlBatch.firstDdl(frames(List.of(alter+expression)),0x10,20);
            assertTrue(GaussDbDdlBatch.historicalChanges(commit,Map.of()).isEmpty(),expression);
        }
    }

    private static void addVarchar(TableSchema table, String name, int width) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = TableSchema.Type.STRING;
        column.sourceType = "GAUSSDB_VARCHAR_BYTE_LENGTH";
        column.length = width;
        table.columns.add(column);
        table.properties.put("pg.oid."+name,"1043");
        table.properties.put("pg.modifier."+name,Integer.toString(width+4));
    }

    private static TableSchema schema(String name) {
        var table = new TableSchema();
        table.id = name;
        table.database = "app";
        table.name = name;
        table.sourceEngine = "GAUSSDB";
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        table.columns.add(id);
        table.primaryKey.add(id.name);
        return table;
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
