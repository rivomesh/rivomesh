package io.github.rivomesh;

import com.sap.db.jdbc.Driver;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.platform.WorkspaceCompatibility;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.LinkedHashMap;
import java.util.List;

public final class HanaCompatibility {
    private static final String CONFIG = """
            formatVersion: 1
            pipelineId: hana-snapshot-fixture
            nodeId: fixture
            source:
              type: SAP_HANA
              database: TENANT
              clusterId: hana-fixture
              username: reader
              topology: SINGLE
              jdbc: {url: "jdbc:sap://fixture:30015"}
            databases: [BUSINESS]
            sourceTables: {BUSINESS: [ORDERS]}
            targets:
              - id: target
                product: POSTGRESQL
                url: jdbc:postgresql://fixture:5432/app
                username: writer
                metadataSchema: sync_meta
                mappings: {BUSINESS: app}
                syncMode: SNAPSHOT_ONLY
            """;

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("missing")) {
            rejects(() -> PipelineConfig.parse(CONFIG, Path.of(".")), "DATABASE_SOURCE_PROVIDER_NOT_INSTALLED");
            return;
        }
        try (var connection = DriverManager.getConnection(Driver.URL); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA SYS");
            sql.execute("CREATE TABLE SYS.M_DATABASE (DATABASE_NAME VARCHAR, SYSTEM_ID VARCHAR)");
            sql.execute("INSERT INTO SYS.M_DATABASE VALUES ('TENANT', 'S01')");
            sql.execute("CREATE TABLE SYS.TABLES (SCHEMA_NAME VARCHAR, TABLE_NAME VARCHAR, TABLE_OID BIGINT,"
                    + " IS_TEMPORARY VARCHAR, IS_USER_DEFINED_TYPE VARCHAR, IS_SYSTEM_TABLE VARCHAR, TABLE_TYPE VARCHAR)");
            sql.execute("INSERT INTO SYS.TABLES VALUES ('BUSINESS','ORDERS',771,'FALSE','FALSE','FALSE','COLUMN')");
            sql.execute("INSERT INTO SYS.TABLES VALUES ('BUSINESS','SYSTEM_TABLE',772,'FALSE','FALSE','TRUE','ROW')");
            sql.execute("CREATE SCHEMA BUSINESS");
            sql.execute("CREATE TABLE BUSINESS.ORDERS(ID INTEGER PRIMARY KEY, LABEL VARCHAR(40))");
            sql.execute("INSERT INTO BUSINESS.ORDERS VALUES (1, 'first'), (2, NULL)");
            sql.execute("CREATE TABLE SYS.TABLE_COLUMNS (SCHEMA_NAME VARCHAR, TABLE_NAME VARCHAR,"
                    + " COLUMN_NAME VARCHAR, DATA_TYPE_NAME VARCHAR, POSITION INTEGER)");
            sql.execute("INSERT INTO SYS.TABLE_COLUMNS VALUES ('BUSINESS','ORDERS','ID','INTEGER',1),"
                    + "('BUSINESS','ORDERS','LABEL','VARCHAR',2)");

            if (args.length>0 && args[0].equals("outbox")) {
                sql.execute("CREATE TABLE BUSINESS.rm_cdc_head(table_name VARCHAR PRIMARY KEY,epoch VARCHAR,last_seq BIGINT)");
                sql.execute("INSERT INTO BUSINESS.rm_cdc_head VALUES('ORDERS','one',0)");
                sql.execute("CREATE TABLE BUSINESS.\"rm_cdc_ORDERS\"(_rm_epoch VARCHAR,_rm_seq BIGINT,"
                        +"_rm_ordinal INT,_rm_side VARCHAR,_rm_count INT,ID INT,LABEL VARCHAR)");
                var input=CONFIG.replace("SNAPSHOT_ONLY","SNAPSHOT_AND_INCREMENTAL");
                if (args.length>1) input=input.replace("type: SAP_HANA", "type: SAP_HANA\n  captureRouteId: TRANSACTIONAL_OUTBOX");
                var incremental=PipelineConfig.parse(input,Path.of("."));
                io.github.rivomesh.api.SourcePosition saved;
                try(var adapter=PipelineSources.open(incremental,"test")) {
                    var initial=adapter.position();
                    connection.setAutoCommit(false);
                    sql.executeUpdate("UPDATE BUSINESS.rm_cdc_head SET last_seq=1");
                    sql.executeUpdate("INSERT INTO BUSINESS.ORDERS VALUES(3,'third')");
                    sql.executeUpdate("INSERT INTO BUSINESS.\"rm_cdc_ORDERS\" VALUES('one',1,1,'I',1,3,'third')");
                    connection.commit();
                    var events=new java.util.concurrent.LinkedBlockingQueue<io.github.rivomesh.cdc.SourceTransaction>();
                    try(var stream=adapter.stream(initial,events::add)) {
                        var tx=events.poll(5,java.util.concurrent.TimeUnit.SECONDS);
                        stream.check();
                        if(tx==null || !"third".equals(tx.changes.getFirst().after.get(1).value))throw new AssertionError();
                        saved=tx.position;
                    }
                }
                sql.executeUpdate("UPDATE BUSINESS.rm_cdc_head SET last_seq=2");
                sql.executeUpdate("DELETE FROM BUSINESS.ORDERS WHERE ID=3");
                sql.executeUpdate("INSERT INTO BUSINESS.\"rm_cdc_ORDERS\" VALUES('one',2,1,'D',1,3,'third')");
                connection.rollback();
                sql.executeUpdate("UPDATE BUSINESS.rm_cdc_head SET last_seq=2");
                sql.executeUpdate("UPDATE BUSINESS.ORDERS SET LABEL='changed' WHERE ID=3");
                sql.executeUpdate("DELETE FROM BUSINESS.ORDERS WHERE ID=3");
                sql.executeUpdate("INSERT INTO BUSINESS.\"rm_cdc_ORDERS\" VALUES "
                        + "('one',2,1,'U0',2,3,'third'),('one',2,1,'U1',2,3,'changed'),('one',2,2,'D',2,3,'changed')");
                connection.commit();
                var replay=new java.util.concurrent.LinkedBlockingQueue<io.github.rivomesh.cdc.SourceTransaction>();
                try(var reopened=PipelineSources.open(incremental,"test");
                    var stream=reopened.stream(saved,replay::add)) {
                    var tx=replay.poll(5,java.util.concurrent.TimeUnit.SECONDS);
                    stream.check();
                    if(tx==null || tx.changes.size()!=2
                            || tx.changes.getFirst().operation!=io.github.rivomesh.cdc.Change.Operation.UPDATE
                            || !"changed".equals(tx.changes.getFirst().after.get(1).value)
                            || tx.changes.getLast().operation!=io.github.rivomesh.cdc.Change.Operation.DELETE
                            || !"changed".equals(tx.changes.getLast().before.get(1).value))
                        throw new AssertionError("HANA outbox replay");
                }
                System.out.println("PASS HANA fixture transaction");
                System.out.println("PASS simulated HANA rollback and update/delete replay after reopen");
                return;
            }

            var config = PipelineConfig.parse(CONFIG, Path.of("."));
            var evidence = new LinkedHashMap<String, Object>();
            evidence.put("fingerprint", config.fingerprint());
            evidence.put("workspace", WorkspaceCompatibility.observe());
            try (var source = PipelineSources.open(config, "fixture-generation")) {
                var table = source.discover().getFirst();
                var cut = source.position();
                source.validateFailover(cut, List.of(cut));
                if (!source.covers(cut, cut)) throw new AssertionError("Native cut rejected");
                try (var snapshot = source.snapshot(table)) {
                    if (!cut.equals(snapshot.baseline())) throw new AssertionError("Snapshot changed the native cut");
                    var rows = snapshot.next(10);
                    if (rows.size() != 2) throw new AssertionError("Incorrect snapshot row count");
                    evidence.put("rows", rows);
                }
                if (Driver.readOnlySnapshots < 4) throw new AssertionError("Expected read-only snapshots");
                evidence.put("position", cut);
                evidence.put("table", table);
                var view = DatabaseStructure.read(config, new DatabaseStructure.Selection(null, "BUSINESS", null, null));
                view.remove("observedAt");
                evidence.put("structure", view);

                sql.execute("UPDATE SYS.M_DATABASE SET SYSTEM_ID='REPLACEMENT'");
                rejects(source::position, "SAP_HANA_SOURCE_IDENTITY_CHANGED");
                sql.execute("UPDATE SYS.M_DATABASE SET SYSTEM_ID='S01'");
                sql.execute("UPDATE SYS.TABLES SET IS_TEMPORARY='TRUE' WHERE TABLE_NAME='ORDERS'");
                rejects(source::discover, "SAP_HANA_SOURCE_TABLE_PROFILE_UNSUPPORTED");
            }
            rejects(() -> PipelineConfig.parse(CONFIG.replace("product: POSTGRESQL", "product: MYSQL")
                    .replace("jdbc:postgresql://", "jdbc:mysql://"), Path.of(".")),
                    "SAP_HANA_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
            var wrongTenant = PipelineConfig.parse(CONFIG.replace("database: TENANT", "database: OTHER"), Path.of("."));
            rejects(() -> PipelineSources.open(wrongTenant, "fixture-generation"), "SAP_HANA_SOURCE_DATABASE_CHANGED");
            System.out.println(Codec.encode(evidence));
        }
    }

    @FunctionalInterface private interface Check { void run() throws Exception; }

    private static void rejects(Check action, String code) throws Exception {
        try {
            action.run();
        } catch (IllegalStateException | IllegalArgumentException failure) {
            if (!code.equals(failure.getMessage())) throw failure;
            return;
        }
        throw new AssertionError("Expected " + code);
    }
}
