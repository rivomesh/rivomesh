import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.util.concurrent.*;
import java.sql.DriverManager;

class OutboxProbe {
    interface Open { SourceAdapter open() throws Exception; }

    static <S> Open checked(io.github.rivomesh.api.DatabaseSourceProvider<S> provider,S settings,
                            io.github.rivomesh.api.DatabaseSourceProvider.Context context) throws Exception {
        provider.validate(settings,16);
        return ()->provider.open(settings,context);
    }
    static Open lower(String product,String url,String user,String password) throws Exception {
        boolean sqli=product.equals("GBASE_8S");
        var schema=sqli?"gbasedbt":"business";
        var provider=product.equals("KINGBASE")
                ?new io.github.rivomesh.KingbaseSourceProvider():new io.github.rivomesh.Gbase8cSourceProvider();
        var source=new io.github.rivomesh.api.DatabaseSourceProvider.NativeSettings("fixture",url,user,password,
                null,true,true,List.of(schema),Map.of(schema,List.of("outbox_orders")),true);
        var context=new io.github.rivomesh.api.DatabaseSourceProvider.Context("probe","one",16,source.databases(),
                source.tables(),(driver,endpoint,login,secret,options)->io.github.rivomesh.JdbcConnections.open(driver,endpoint,login,secret));
        String prefix=sqli?"":"business.";
        try(var db=connect(product,url,user,password);var sql=db.createStatement()){
            sql.execute("CREATE TABLE "+prefix+"outbox_orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL)");
            sql.execute("CREATE TABLE "+prefix+"rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT)");
            sql.execute("CREATE TABLE "+prefix+"rm_cdc_outbox_orders(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,"
                    +"_rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side))");
            sql.execute("INSERT INTO "+prefix+"outbox_orders VALUES(1,10)");
            sql.execute("INSERT INTO "+prefix+"rm_cdc_head VALUES('outbox_orders','run',0)");
        }
        if (Set.of("GREENPLUM","CLOUDBERRY").contains(product)) {
            var settings=new io.github.rivomesh.CoordinatedJdbcSnapshot.Settings(product,"org.postgresql.Driver",
                    url,user,password,"postgres","fixture",source.databases(),source.tables());
            var coordinator = AnalyticalJdbcProfile.mpp(product);
            try (var full = new io.github.rivomesh.CoordinatedJdbcSnapshot(settings, coordinator,
                    io.github.rivomesh.JdbcConnections::open);
                 var db = connect(product, url, user, password); var sql = db.createStatement();
                 var oid = sql.executeQuery("SELECT 'business.outbox_orders'::regclass::oid::text")) {
                var tables = full.discover();
                check(oid.next() && tables.size() == 1);
                var table = tables.getFirst();
                var position = full.position();
                String expected = Codec.sha256(String.join("\n", "fixture", position.getPayload().get("system"),
                        schema, "outbox_orders", oid.getString(1)));
                check(expected.equals(table.id) && table.primaryKey.equals(List.of("id")) && !table.columns.getFirst().nullable);
                try (var cursor = full.snapshot(table)) {
                    check(position.equals(cursor.baseline()) && cursor.next(2).getFirst().get(1).value.equals("10"));
                }
            }
            var missing = new io.github.rivomesh.CoordinatedJdbcSnapshot.Settings(product, settings.driver(), url,
                    user, password, settings.database(), settings.cluster(), settings.schemas(),
                    Map.of(schema, List.of("outbox_orders", "missing_orders")));
            try (var full = new io.github.rivomesh.CoordinatedJdbcSnapshot(missing, coordinator,
                    io.github.rivomesh.JdbcConnections::open)) {
                try {
                    full.discover();
                    throw new AssertionError("Accepted incomplete catalog");
                } catch (IllegalStateException denied) {
                    check((product + "_SOURCE_TABLE_SCOPE_UNAVAILABLE").equals(denied.getMessage()));
                }
            }
            System.out.println("PASS " + product + " snapshot identity, primary key and missing table rejection");
            return ()->new io.github.rivomesh.CoordinatedJdbcSnapshot(settings,coordinator,
                    io.github.rivomesh.JdbcConnections::open).withTransactionalOutbox(16);
        }
        if (sqli) {
            var sqlI = new io.github.rivomesh.SqlISnapshotProvider();
            var full = new io.github.rivomesh.api.DatabaseSourceProvider.NativeSettings(
                    "fixture",url,user,password,null,true,false,source.databases(),source.tables(),true);
            try (var snapshotOnly = checked(sqlI,
                    new io.github.rivomesh.JdbcCatalogSnapshotProvider.Settings(full,"rm_catalog"),context).open()) {
                var table = snapshotOnly.discover().getFirst();
                check(table.primaryKey.equals(List.of("id")) && !table.columns.getFirst().nullable);
                try (var snapshot = snapshotOnly.snapshot(table)) {
                    check(snapshot.next(2).getFirst().get(1).value.equals("10"));
                }
            }
            System.out.println("PASS GBASE_8S snapshot-only native primary key and nullability");
            return checked(sqlI,new io.github.rivomesh.JdbcCatalogSnapshotProvider.Settings(source,"rm_catalog"),context);
        }
        return checked(provider,new io.github.rivomesh.PgCompatibleSnapshotProvider.Settings(
                source,url.substring(url.lastIndexOf('/')+1)),context);
    }
    static java.sql.Connection connect(String product,String url,String user,String password)throws Exception{
        return switch(product) {
            case "GBASE_8S" -> io.github.rivomesh.JdbcConnections.open("com.gbasedbt.jdbc.Driver",url,user,password);
            case "KINGBASE" -> io.github.rivomesh.JdbcConnections.open("com.kingbase8.Driver",url,user,password);
            case "GBASE_8C" -> io.github.rivomesh.JdbcConnections.open("com.gbase8c.Driver",url,user,password);
            default -> DriverManager.getConnection(url,user,password);
        };
    }
    static Open upper(String product,String url,String user,String password) throws Exception {
        String schema=switch(product) {
            case "IBM_DB2" -> "DB2INST1";
            case "SAP_HANA" -> "RM"+UUID.randomUUID().toString().replace("-","").substring(0,12).toUpperCase(Locale.ROOT);
            case "DM","OSCAR" -> "SYSDBA";
            case "H2_DATABASE" -> "PUBLIC";
            default -> throw new IllegalArgumentException(product);
        };
        String database=switch(product) {
            case "IBM_DB2" -> "RMTEST";
            case "OSCAR" -> "OSRDB";
            case "SAP_HANA" -> "HXE";
            default -> "GRID";
        };
        if(product.equals("DM"))try(var db=DriverManager.getConnection(url,user,password);var sql=db.createStatement();
                  var rows=sql.executeQuery("SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL")){
            rows.next(); database=rows.getString(1);
        }
        var source=new io.github.rivomesh.api.DatabaseSourceProvider.NativeSettings("fixture",url,user,password,
                null,true,true,List.of(schema),Map.of(schema,List.of("ORDERS")),true);
        var settings=new io.github.rivomesh.JdbcCatalogSnapshotProvider.Settings(source,database);
        // Polling and position checks can run concurrently. A single read must never
        // open an independent catalog session while its snapshot transaction is live.
        var previous = new ThreadLocal<java.sql.Connection>();
        var context=new io.github.rivomesh.api.DatabaseSourceProvider.Context("probe","one",16,source.databases(),
                source.tables(),(driver,endpoint,login,secret,options)->{
                    if (!product.equals("H2_DATABASE")) return DriverManager.getConnection(endpoint,login,secret);
                    var last = previous.get();
                    if (last != null && !last.isClosed()) throw new java.sql.SQLException("Nested snapshot connection");
                    var connection = DriverManager.getConnection(endpoint,login,secret);
                    previous.set(connection);
                    return connection;
                });
        try(var db=DriverManager.getConnection(url,user,password);var sql=db.createStatement()){
            if(product.equals("SAP_HANA")) {
                try(var tenant=sql.executeQuery("SELECT DATABASE_NAME FROM SYS.M_DATABASE")){
                    check(tenant.next() && database.equals(tenant.getString(1)));
                    System.out.println("HXE "+db.getMetaData().getDatabaseProductVersion());
                }
                sql.execute("CREATE SCHEMA "+schema);
                sql.execute("SET SCHEMA "+schema);
            }
            sql.execute("CREATE TABLE ORDERS(id BIGINT PRIMARY KEY,n BIGINT NOT NULL)");
            sql.execute("CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT)");
            sql.execute("CREATE TABLE \"rm_cdc_ORDERS\"(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,"
                    +"_rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side))");
            sql.execute("INSERT INTO orders VALUES(1,10)");
            sql.execute("INSERT INTO rm_cdc_head VALUES('ORDERS','run',0)");
        }
        if(product.equals("SAP_HANA"))return checked(new io.github.rivomesh.hana.HanaProvider(),
                new io.github.rivomesh.hana.HanaProvider.Settings(source,database),context);
        if(product.equals("IBM_DB2"))return checked(new io.github.rivomesh.Db2SourceProvider(),
                new io.github.rivomesh.Db2SourceProvider.Settings(source,database,url),context);
        var provider = ServiceLoader.load(io.github.rivomesh.api.DatabaseSourceProvider.class).stream()
                .filter(p -> io.github.rivomesh.JdbcCatalogSnapshotProvider.class.isAssignableFrom(p.type()))
                .map(p -> (io.github.rivomesh.JdbcCatalogSnapshotProvider)p.get())
                .filter(p -> p.product().equals(product)).findFirst().orElseThrow();
        return checked(provider,settings,context);
    }

    static void verify(java.sql.Statement sql, String target, String... expected) throws Exception {
        var actual = new ArrayList<String>();
        try (var rows = sql.executeQuery("SELECT * FROM " + target + " ORDER BY 1")) {
            while (rows.next()) actual.add(rows.getString(1) + "," + rows.getString(2));
        }
        check(actual.equals(List.of(expected)));
    }

    static void deliver(String product, TableSchema table, List<List<Cell>> rows,
                        SourceTransaction first, SourceTransaction deletion) throws Exception {
        String port = System.getenv("RIVOMESH_FIXTURE_PG_PORT");
        if (port == null) return;
        String schema = "sink_" + UUID.randomUUID().toString().substring(0,8);
        var settings = new JdbcSink.Settings();
        settings.pipelineId = "pipeline";
        settings.id = "target";
        settings.generation = first.streamGeneration;
        settings.fingerprint = Codec.sha256("config");
        settings.metadataSchema = schema + "_meta";
        settings.databases.put(table.database, schema);
        settings.sourceProduct = product;
        settings.product = TargetProduct.PROVIDED_JDBC;
        settings.jdbcPolicy = new JdbcTargets.Policy(JdbcTargets.require("POSTGRESQL"), Map.of());
        settings.driver = settings.jdbcPolicy.entry().provider().jdbcDriver();
        settings.url = "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(port) + "/postgres";
        settings.username = "postgres";
        settings.password = Objects.requireNonNull(System.getenv("RIVOMESH_FIXTURE_PG_PASSWORD"));
        var manifest = new Journal.SnapshotState();
        manifest.tableId = table.id;
        manifest.schemaVersion = table.version;
        manifest.snapshotId = UUID.randomUUID().toString();
        manifest.state = "COMPLETE";
        manifest.nextPart = 1;
        manifest.rows = rows.size();
        var part = new Journal.SnapshotPart();
        part.rows = rows;
        String target = schema + ".\"" + table.name.replace("\"", "\"\"") + "\"";
        try (var db = DriverManager.getConnection(settings.url, settings.username, settings.password);
             var sql = db.createStatement()) {
            try (var sink = new JdbcSink(settings)) {
                sink.activate(1);
                sink.prepare(1, table);
                sink.beginSnapshot(1, table, manifest);
                sink.snapshotPart(1, table, manifest.snapshotId, part);
                sink.finishSnapshot(1, table, manifest);
                verify(sql, target, "1,10");
                // Force a conflict on the second change and verify rollback of the first.
                sql.executeUpdate("INSERT INTO " + target + " VALUES (2,99)");
                try {
                    sink.apply(1, 1, first);
                    throw new AssertionError("Expected duplicate key");
                } catch (java.sql.SQLException conflict) {
                    if (!"23505".equals(conflict.getSQLState())) throw conflict;
                }
                check(sink.checkpoint().sequence == 0);
                verify(sql, target, "1,10", "2,99");
                String column = table.columns.get(1).name.replace("\"", "\"\"");
                check(sql.executeUpdate("DELETE FROM " + target + " WHERE \"" + column + "\" = 99") == 1);
                sink.apply(1, 1, first);
                sink.apply(1, 1, first);
                check(sink.checkpoint().sequence == 1);
                verify(sql, target, "1,11", "2,20");
            }
            try (var sink = new JdbcSink(settings)) {
                sink.activate(2);
                sink.prepare(2, table);
                check(sink.checkpoint().sequence == 1);
                sink.apply(2, 2, deletion);
                check(sink.checkpoint().sequence == 2);
                verify(sql, target, "1,11");
            }
        }
        System.out.println("PASS " + product + " -> PostgreSQL snapshot, rollback, replay and resume");
    }

    static void check(boolean pass) { if (!pass) throw new AssertionError(); }
    // Exercise the same durable store used by the local task engine.
    static SourceTransaction persist(String directory, TableSchema table,
                                     io.github.rivomesh.api.SourcePosition initial,
                                     SourceTransaction tx, int sequence) throws Exception {
        if (directory == null) return tx;
        var settings = new JdbcJournal.Settings();
        settings.driver = "org.h2.Driver";
        settings.url = "jdbc:h2:file:" + directory + "/journal;WRITE_DELAY=0";
        settings.pipelineId = "pipeline";
        try (var journal = new JdbcJournal(settings)) {
            journal.initialize(Codec.sha256("config"), "journal-generation", List.of("target"));
            var lease = journal.claim("writer", 30000);
            if (sequence == 1) {
                journal.baseline(lease, initial);
                journal.saveSchema(lease, table);
            }
            check(journal.append(lease, tx) == sequence);
            journal.release(lease);
        }
        try (var journal = new JdbcJournal(settings)) {
            journal.initialize(Codec.sha256("config"), "journal-generation", List.of("target"));
            check(journal.captured().equals(tx.position));
            var lease = journal.claim("replacement", 30000);
            check(journal.append(lease, tx) == sequence);
            var records = journal.read("target", 10);
            check(records.size() == sequence);
            var recovered = records.getLast();
            check(recovered.sequence == sequence && recovered.transaction.id.equals(tx.id));
            journal.release(lease);
            return recovered.transaction;
        }
    }

    public static void main(String[] args) throws Exception {
        String product=args[0], url=args[1], user=args[2], password=System.getenv("OUTBOX_PASSWORD");
        if(product.equals("OSCAR"))Class.forName("com.oscar.Driver");
        var profile=DatabaseSources.compatibleSnapshot(product);
        var cfg=new SourceSettings(NativeSnapshots.login(url,user,password),"fixture",null,List.of("grid"),Map.of("grid",List.of("orders")));
        boolean pg=Set.of("KINGBASE","GBASE_8C","GBASE_8S","GREENPLUM","CLOUDBERRY").contains(product);
        String prefix=product.equals("GBASE_8S")?"":"business.";
        boolean upperCase=Set.of("H2_DATABASE","DM","IBM_DB2","OSCAR","SAP_HANA").contains(product);
        Open factory=pg?lower(product,url,user,password):upperCase?upper(product,url,user,password):()->profile.openChanges(cfg,"external_journal",16);
        Open unbound = factory;
        factory = () -> {
            var source = unbound.open();
            ((JournalBoundSource)source).bindGeneration("journal-generation");
            return source;
        };
        String store = System.getenv("RIVOMESH_TEST_OUTBOX_STORE");
        var events=new LinkedBlockingQueue<SourceTransaction>();
        try(var db=connect(product,url,user,password);var sql=db.createStatement();
            var adapter=factory.open()) {
            var table=adapter.discover().getFirst();
            if(product.equals("SAP_HANA")){
                check(table.database.matches("RM[A-F0-9]{12}"));
                sql.execute("SET SCHEMA "+table.database);
            }
            check(!table.columns.getFirst().nullable && table.primaryKey.contains(table.columns.getFirst().name));
            var initial=adapter.position();
            List<List<Cell>> rows;
            try(var snap=adapter.snapshot(table)) {
                check(snap.baseline().equals(initial));
                rows=snap.next(2);
                check(rows.getFirst().get(1).value.equals("10"));
            }
            var orders=pg?prefix+"outbox_orders":"orders";
            var head=pg?prefix+"rm_cdc_head":"rm_cdc_head";
            var images=pg?prefix+"rm_cdc_outbox_orders":upperCase?"\"rm_cdc_ORDERS\"":"rm_cdc_orders";
            db.setAutoCommit(false);
            sql.executeUpdate("UPDATE "+head+" SET last_seq=1");
            sql.executeUpdate("UPDATE "+orders+" SET n=11 WHERE id=1");
            sql.executeUpdate("INSERT INTO "+orders+" VALUES(2,20)");
            sql.executeUpdate("INSERT INTO "+images+" VALUES ('run',1,1,'U0',2,1,10)");
            sql.executeUpdate("INSERT INTO "+images+" VALUES ('run',1,1,'U1',2,1,11)");
            sql.executeUpdate("INSERT INTO "+images+" VALUES ('run',1,2,'I',2,2,20)");
            db.commit();
            adapter.validateFailover(initial,List.of(initial));
            SourceTransaction tx;
            try(var stream=adapter.stream(initial,events::add)) {
                tx=events.poll(10,TimeUnit.SECONDS);
                stream.check();
                check(tx!=null && "journal-generation".equals(tx.streamGeneration) && tx.changes.size()==2 && tx.changes.getFirst().before.get(1).value.equals("10")
                    && tx.changes.getFirst().after.get(1).value.equals("11") && tx.changes.getLast().operation==Change.Operation.INSERT);
                check(adapter.includes(adapter.position(),tx.id) && !adapter.includes(initial,tx.id));
            }
            tx = persist(store,table,initial,tx,1);
            if (product.equals("H2_DATABASE")) {
                var legacy = new io.github.rivomesh.api.SourcePosition(1,adapter.type(),"fixture",
                        Map.of("epoch","run","table",table.id,"sequence","1"));
                check(legacy.equals(tx.position));
                tx.position = legacy;
            }
            sql.executeUpdate("UPDATE "+head+" SET last_seq=2");
            sql.executeUpdate("DELETE FROM "+orders+" WHERE id=2");
            sql.executeUpdate("INSERT INTO "+images+" VALUES ('run',2,1,'D',1,2,20)");
            db.commit();
            try(var restarted=factory.open();
                var stream=restarted.stream(tx.position,events::add)) {
                var deleted=events.poll(10,TimeUnit.SECONDS);
                stream.check();
                check(deleted!=null && "journal-generation".equals(deleted.streamGeneration) && deleted.changes.getFirst().operation==Change.Operation.DELETE);
                deleted = persist(store,table,initial,deleted,2);
                deliver(product,table,rows,tx,deleted);
                sql.executeUpdate("UPDATE "+head+" SET last_seq=3");
                db.commit();
                try {
                    restarted.validateFailover(deleted.position,List.of(initial));
                    throw new AssertionError("Failover accepted missing change images");
                } catch (IllegalStateException gap) {
                    check("SOURCE_LOG_GAP".equals(gap.getMessage()));
                }
                for(int i=0;i<50;i++) {
                    Thread.sleep(100);
                    try { stream.check(); }
                    catch(IllegalStateException gap) {
                        check("SOURCE_LOG_GAP".equals(gap.getMessage()) && events.isEmpty());
                        if (Set.of("H2_DATABASE","CLOUDBERRY","GREENPLUM").contains(product)) {
                            // Same last sequence and journal generation, different producer epoch.
                            sql.executeUpdate("UPDATE "+head+" SET epoch='recreated', last_seq=2");
                            db.commit();
                            try (var replacement = factory.open()) {
                                try {
                                    replacement.validateFailover(deleted.position,List.of());
                                    throw new AssertionError("Accepted a checkpoint from the previous epoch");
                                } catch (IllegalStateException mismatch) {
                                    check("SOURCE_LOG_GAP".equals(mismatch.getMessage()));
                                    System.out.println("PASS rejected previous outbox epoch");
                                }
                                if (product.equals("H2_DATABASE")) {
                                    var headPosition = replacement.position();
                                    sql.execute("ALTER TABLE ORDERS ADD COLUMN ADDED BIGINT");
                                    db.commit();
                                    try {
                                        replacement.validateFailover(headPosition, List.of());
                                        throw new AssertionError("Accepted schema drift");
                                    } catch (IllegalStateException drift) {
                                        check("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN".equals(drift.getMessage()));
                                    }
                                    System.out.println("PASS H2 schema drift rejected in the head transaction");
                                }
                            }
                        }
                        System.out.println("PASS "+product+" snapshot, ordered insert/update/delete, resume and gap");
                        return;
                    }
                }
                throw new AssertionError("Missing gap detection");
            }
        }
    }
}
