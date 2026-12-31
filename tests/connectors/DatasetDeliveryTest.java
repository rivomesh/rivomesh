package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.cdc.routing.*;
import io.github.rivomesh.cdc.routing.LogicalDataset.*;
import io.github.rivomesh.cdc.routing.TargetLayout.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.*;
import java.sql.DriverManager;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class DatasetDeliveryTest {
    @TempDir Path directory;
    final FanoutDispatcherTest db = new FanoutDispatcherTest();
    final PipelineConfig config = new PipelineConfig();
    final TableSchema a = table("orders_00"), b = table("orders_01");

    static TableSchema table(String name) {
        var table = new TableSchema();
        table.database = "sales";
        table.name = name;
        table.id = TableSchema.identity("sales","",name);
        for (String field : List.of("id","tenant"))
            table.columns.add(TableSchema.Column.projected(field, TableSchema.Type.INT64, false));
        table.primaryKey = List.of("id");
        return table;
    }

    static List<Cell> row(int id, int tenant) {
        return List.of(Cell.value(""+id), Cell.value(""+tenant));
    }

    PipelineConfig.Target target(String id, String product, String url) {
        var target = new PipelineConfig.Target();
        target.id = id;
        target.url = url;
        target.setProductId(product);
        target.mappings.put("sales", "sales_replica");
        config.targets.add(target);
        return target;
    }

    DatasetProjection projection(MergeMode mode, String... targets) {
        config.source.clusterId = "source";
        var inputs = List.of(a,b).stream().map(t ->
                new SourceSelection("source",t.database,t.schema,t.name)).toList();
        var sharded = targets.length > 1;
        var mod = new RuleCompiler.Definition("MODULO", 1,
                Codec.JSON.valueToTree(Map.of("field","tenant","buckets",targets.length)));
        var dataset = new LogicalDataset("orders", inputs, mode,
                sharded ? Distribution.SHARDED : Distribution.SINGLE, sharded ? mod : null);
        var bindings = new ArrayList<Binding>();
        for (int i=0; i<targets.length; i++)
            bindings.add(new Binding(sharded ? List.of(""+i) : List.of(),
                    new Location(targets[i], null, "sales_replica", "orders"+i, null)));
        config.datasetRouting = new DatasetRouting(1, dataset, bindings, null, null);
        return config.datasetRouting.compile(config, List.of(b,a));
    }

    Map<String,Journal.SnapshotState> seed(JdbcJournal journal, Journal.Lease lease) throws Exception {
        var result = new TreeMap<String,Journal.SnapshotState>();
        for (var table : List.of(a,b)) {
            var manifest = journal.beginSnapshot(lease, "source", table, new JournalTest().transaction(1).position);
            journal.appendSnapshot(lease, manifest, 0, List.of(row(1,0)));
            journal.finishSnapshot(lease, manifest);
            result.put(table.id, journal.snapshot("source", table.id));
        }
        return result;
    }

    Change update() {
        var change = new Change();
        change.tableId = a.id;
        change.operation = Change.Operation.UPDATE;
        change.before = row(1,0);
        change.after = row(2,1);
        change.eventId = "update";
        return change;
    }

    @Test void uncertainCrossDatabaseCommitAndLeaseTakeoverKeepBothOverlappingKeys() throws Exception {
        db.directory = directory;
        var left = db.target("fast");
        var right = db.target("slow");
        target("fast","H2",left.url);
        target("slow","H2",right.url);
        var projection = projection(MergeMode.KEYED_MERGE, "fast","slow");
        assertEquals(new DatasetPreview(64,0,List.of(32,32)),projection.preview());
        try (var journal = new JdbcJournal(db.journal())) {
            new JournalTest().initialize(journal);
            var lease = journal.claim("first",30000);
            var snapshots = seed(journal,lease);
            try (var first = new FanoutDispatcherTest.FaultSink(new JdbcSink(left)); var second = new JdbcSink(right)) {
                var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",first,"slow",second),()->{});
                group.snapshot(snapshots);
                assertEquals(2, JdbcSinkTest.count(left,"orders0"));
                assertEquals(0, JdbcSinkTest.count(right,"orders1"));
                assertEquals(2, journal.collectSnapshots(lease, 100));
                first.uncertainCommit=true;
                journal.append(lease,JdbcSinkTest.transaction(2,update()));
                assertThrows(java.io.IOException.class, () -> group.drain(5, r->r.transaction));
                assertTrue(journal.subscriptions().stream().allMatch(sub -> sub.acknowledged == 0));
                assertEquals(1, first.checkpoint().sequence);
                assertEquals(0, second.checkpoint().sequence);
            }
            journal.release(lease);
            var next = journal.claim("second",30000);
            try (var first = JdbcSink.existing(left); var second = JdbcSink.existing(right)) {
                var group = new DatasetDispatcher(projection,journal,next,Map.of("fast",first,"slow",second),()->{});
                group.snapshot(snapshots);
                assertThrows(IllegalStateException.class, ()-> first.activate(lease.epoch));
                assertEquals(1, group.drain(5,r->r.transaction));
                assertEquals(0, group.drain(5,r->r.transaction));
                assertEquals(1, JdbcSinkTest.count(left,"orders0"));
                assertEquals(1, JdbcSinkTest.count(right,"orders1"));
                var delete = update();
                delete.before = delete.after;
                delete.after = null;
                delete.operation = Change.Operation.DELETE;
                journal.append(next,JdbcSinkTest.transaction(3,delete));
                journal.append(next,JdbcSinkTest.transaction(4));
                assertEquals(2,group.drain(5,r->r.transaction));
                assertEquals(0, JdbcSinkTest.count(right,"orders1"));
                assertEquals(1, JdbcSinkTest.count(left,"orders0"));
                assertTrue(journal.subscriptions().stream().allMatch(sub -> sub.acknowledged == 3));
            }
        }
    }

    @Test void localMoveRollsBackTogetherAndMissingImagesNeverWrite() throws Exception {
        db.directory=directory;
        var settings = db.target("fast");
        target("fast","H2",settings.url);
        var projection = projection(MergeMode.KEYED_MERGE,"fast","fast");
        var resolved = config.destinationTables(List.of(b,a)).apply("fast");
        assertEquals(projection.tables("fast").stream().map(t -> t.id).toList(),resolved.stream().map(t -> t.id).toList());
        assertEquals(Set.of("orders0","orders1"),Set.copyOf(resolved.stream().map(t -> t.name).toList()));
        try (var journal = new JdbcJournal(db.journal()); var sink = new JdbcSink(settings)) {
            journal.initialize(settings.fingerprint,"generation",List.of("fast"));
            var lease = journal.claim("worker",30000);
            var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
            group.snapshot(seed(journal,lease));
            var bad = update();
            bad.before = List.of(Cell.value("1"),Cell.missing());
            assertThrows(IllegalArgumentException.class, () -> projection.transactions(JdbcSinkTest.transaction(2,bad)));
            var duplicate = update();
            duplicate.operation = Change.Operation.INSERT;
            duplicate.before = null;
            duplicate.eventId = "other";
            var tx = JdbcSinkTest.transaction(2,update(),duplicate);
            assertThrows(java.sql.SQLException.class, ()->sink.apply(lease.epoch,1,projection.transactions(tx).get("fast")));
            assertEquals(2, JdbcSinkTest.count(settings,"orders0"));
            assertEquals(0, JdbcSinkTest.count(settings,"orders1"));
            assertEquals(0,sink.checkpoint().sequence);
            journal.append(lease,JdbcSinkTest.transaction(2,update()));
            assertEquals(1,group.drain(5,r->r.transaction));
            assertEquals(1, JdbcSinkTest.count(settings,"orders0"));
            assertEquals(1, JdbcSinkTest.count(settings,"orders1"));
        }
    }

    @Test void changelogStoresOriginalOperationsAndReplaysStableIds() throws Exception {
        db.directory = directory;
        var settings = db.target("fast");
        target("fast","H2",settings.url);
        var projection = projection(MergeMode.CHANGELOG,"fast");
        try (var journal = new JdbcJournal(db.journal()); var sink = new JdbcSink(settings)) {
            journal.initialize(settings.fingerprint,"generation",List.of("fast"));
            var lease = journal.claim("worker",30000);
            var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
            group.snapshot(seed(journal,lease));
            var op = update();
            op.operation = Change.Operation.INSERT;
            op.before = null;
            op.eventId = "insert";
            var del = update();
            del.operation = Change.Operation.DELETE;
            del.after = null;
            del.eventId = "delete";
            var tx = JdbcSinkTest.transaction(2,op,update(),del);
            journal.append(lease,tx);
            assertEquals(1,group.drain(5,r->r.transaction));
            sink.checkpoint().requireTransaction(1,projection.transactions(tx).get("fast"));
            try (var connection = DriverManager.getConnection(settings.url);
                 var stmt = connection.createStatement();
                 var rows = stmt.executeQuery("""
                     SELECT "_rm_operation" FROM "sales_replica"."orders0" ORDER BY 1""")) {
                var ops = new ArrayList<String>();
                while (rows.next()) ops.add(rows.getString(1));
                assertEquals(List.of("DELETE","INSERT","SNAPSHOT","SNAPSHOT","UPDATE"),ops);
            }
        }
    }

    @Test void parquetMergesPhysicalRowsAndSealsJustOneFile() throws Exception {
        db.directory = directory;
        String name = "dataset_" + UUID.randomUUID().toString().replace("-","");
        var root = Path.of(System.getenv().getOrDefault("RIVOMESH_PARQUET_ROOT","data/parquet")).resolve(name);
        Files.createDirectories(root);
        var target = target("lake","PARQUET","parquet://local/"+name);
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        config.pipelineId="pipeline";
        config.source.type="POSTGRESQL";
        var projection = projection(MergeMode.UNION_ALL,"lake");
        var settings = db.journal();
        settings.snapshotOnlyTargets = Set.of("lake");
        try (var journal = new JdbcJournal(settings)) {
            journal.initialize(config.fingerprint(),"generation",List.of("lake"));
            var lease = journal.claim("worker",30000);
            var snapshots = seed(journal,lease);
            try (var sink = PipelineSinks.open(config,target,"generation",journal,lease,0)) {
                var group = new DatasetDispatcher(projection,journal,lease,Map.of("lake",sink),()->{});
                group.snapshot(snapshots);
                group.snapshot(snapshots);
            }
            try (var files = Files.list(root)) {
                assertEquals(1,files.filter(p->p.toString().endsWith(".parquet")).count());
            }
            try (var engine = DriverManager.getConnection("jdbc:duckdb:");
                 var query = engine.prepareStatement("SELECT count(*), count(distinct _rm_source), sum(id) FROM read_parquet(?)")) {
                query.setString(1,root.resolve("sales_replica__orders0.parquet").toAbsolutePath().toString());
                try (var rows = query.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(2,rows.getInt(1));
                    assertEquals(2,rows.getInt(2));
                    assertEquals(2,rows.getInt(3));
                }
            }
        } finally {
            try (var files = Files.walk(root)) {
                for (var file : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(file);
            }
        }
    }
    @Test void crossDatabaseTablesUseOnePhysicalDestinationAndValidatedConfig() throws Exception {
        db.directory = directory;
        b.database = "archive";
        b.id = TableSchema.identity(b.database,b.schema,b.name);
        config.pipelineId = "pipeline";
        config.source.username = "reader";
        config.databases = List.of("sales","archive");
        config.sourceTables = Map.of("sales",List.of(a.name),"archive",List.of(b.name));
        String port = System.getenv("RM026_PG_PORT");
        var settings = db.target("fast");
        var target = target("fast","POSTGRESQL","jdbc:postgresql://127.0.0.1:" + (port == null ? 5432 : port) + "/postgres");
        target.username = "postgres";
        target.mappings.put("archive", "archive_replica");
        var projection = projection(MergeMode.KEYED_MERGE,"fast");
        config.validate();
        var yaml = new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory());
        var restored = PipelineConfig.parse(yaml.writeValueAsString(config),directory);
        assertEquals(Codec.encode(config.datasetRouting),Codec.encode(restored.datasetRouting));
        assertEquals(config.fingerprint(),restored.fingerprint());
        assertEquals(projection.reference(),restored.datasetRouting.compile(restored,List.of(a,b)).reference());
        assertEquals(1, ((List<?>)ProjectionPreview.inspect(config,List.of(a,b)).get("tables")).size());
        if (port != null) {
            target.password = Objects.requireNonNull(System.getenv("RM026_PG_PASSWORD"));
            settings = config.targetSettings(target,"generation");
        }
        try (var journal = new JdbcJournal(db.journal()); var sink = new JdbcSink(settings)) {
            journal.initialize(config.fingerprint(),"generation",List.of("fast"));
            var lease = journal.claim("writer",30000);
            var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
            group.snapshot(seed(journal,lease));
            journal.append(lease,JdbcSinkTest.transaction(2,update()));
            assertEquals(1,group.drain(3,r->r.transaction));
            try (var conn = DriverManager.getConnection(settings.url,settings.username,settings.password);
                 var stmt = conn.createStatement();
                 var rows = stmt.executeQuery("""
                         SELECT count(*), count(distinct "_rm_source"), sum("id") FROM "sales_replica"."orders0" """)) {
                assertTrue(rows.next());
                assertEquals(2,rows.getInt(1));
                assertEquals(2,rows.getInt(2));
                assertEquals(3,rows.getInt(3));
            }
        }
    }

    @Test void strictRejectsDriftUnionFillsNullAndExplicitMappingAlignsColumns() {
        target("fast","H2","jdbc:h2:mem:align");
        projection(MergeMode.KEYED_MERGE,"fast");
        var route = config.datasetRouting;
        b.columns.getLast().name = "tenant_code";
        assertThrows(IllegalArgumentException.class, () -> route.compile(config,List.of(a,b)));
        var union = new DatasetRouting(1,route.dataset(),route.bindings(),DatasetRouting.Alignment.UNION_COLUMNS,null);
        var p = union.compile(config,List.of(b,a));
        var projected = p.project(b.id,row(1,3),"x",Change.Operation.SNAPSHOT);
        assertEquals(List.of(Cell.value("1"),Cell.value(null),Cell.value("3")),projected.image().subList(0,3));
        var explicit = new DatasetRouting(1,route.dataset(),route.bindings(),DatasetRouting.Alignment.EXPLICIT_MAPPING,
                List.of(Map.of(),Map.of("tenant_code","tenant")));
        p = explicit.compile(config,List.of(a,b));
        assertEquals(row(1,3),p.project(b.id,row(1,3),"x",Change.Operation.SNAPSHOT).image().subList(0,2));
        assertNotEquals(projected.output().table().id,p.outputs().getFirst().table().id);
    }

    @Test void restartAfterFirstSnapshotChunkAndRequireAllManifestsBeforePublishing() throws Exception {
        db.directory = directory;
        var settings = db.target("fast");
        target("fast","H2",settings.url);
        var projection = projection(MergeMode.KEYED_MERGE,"fast");
        try (var journal = new JdbcJournal(db.journal())) {
            journal.initialize(config.fingerprint(),"generation",List.of("fast"));
            var lease = journal.claim("first",30000);
            var snapshots = seed(journal,lease);
            try (var sink = new JdbcSink(settings)) {
                var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
                assertThrows(IllegalStateException.class,()->group.snapshot(Map.of(a.id,snapshots.get(a.id))));
                var output = projection.tables("fast").getFirst();
                var interrupted = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{
                    if (JdbcSinkTest.count(settings,"orders0") > 0) throw new java.io.IOException("stop");
                });
                sink.activate(lease.epoch);
                sink.prepare(lease.epoch,output);
                assertThrows(java.io.IOException.class,()->interrupted.snapshot(snapshots));
                assertEquals(1,JdbcSinkTest.count(settings,"orders0"));
            }
            journal.release(lease);
            var next = journal.claim("second",30000);
            try (var sink = JdbcSink.existing(settings)) {
                var group = new DatasetDispatcher(projection,journal,next,Map.of("fast",sink),()->{});
                group.snapshot(snapshots);
                group.snapshot(snapshots);
                assertEquals(2,JdbcSinkTest.count(settings,"orders0"));
            }
        }
    }

    DatasetProjection indexed(DatasetRouting.Conflict policy,String field) {
        projection(MergeMode.KEYED_MERGE,"fast");
        var route = config.datasetRouting;
        config.datasetRouting = new DatasetRouting(1,route.dataset(),route.bindings(),null,null,policy,field,true);
        return config.datasetRouting.compile(config,List.of(a,b));
    }

    @Test void conflictModesUseTypedOrderStableTiesAndRejectDuplicateGlobalKeys() {
        target("fast","H2","jdbc:h2:mem:rank");
        var reject = indexed(DatasetRouting.Conflict.REJECT,null);
        assertThrows(IllegalStateException.class,()->reject.outranks(b.id,row(1,20),a.id,row(1,10)));
        var version = indexed(DatasetRouting.Conflict.VERSION,"tenant");
        assertTrue(version.outranks(b.id,row(1,10),a.id,row(1,2)));
        assertFalse(version.outranks(a.id,row(1,2),b.id,row(1,10)));
        assertNotEquals(version.outranks(a.id,row(1,2),b.id,row(1,2)),version.outranks(b.id,row(1,2),a.id,row(1,2)));
        assertThrows(IllegalArgumentException.class,()->indexed(DatasetRouting.Conflict.EVENT_TIME,"tenant"));
        for (var t : List.of(a,b)) t.columns.get(1).type=TableSchema.Type.TIMESTAMP;
        var time = indexed(DatasetRouting.Conflict.EVENT_TIME,"tenant");
        assertTrue(time.outranks(b.id,List.of(Cell.value("1"),Cell.value("2026-01-01T00:30:00Z")),
                a.id,List.of(Cell.value("1"),Cell.value("2026-01-01T08:00:00+08:00"))));
    }

    @Test void sparseDeleteRestoresRunnerUpOnceAfterLostCommitAndMissingIdentityBlocks() throws Exception {
        db.directory = directory;
        var settings = db.target("fast");
        target("fast","H2",settings.url);
        var projection = indexed(DatasetRouting.Conflict.PRIORITY,null);
        var schemas = Map.of(a.id,a,b.id,b);
        try (var journal = new JdbcJournal(db.journal())) {
            journal.initialize(config.fingerprint(),"generation",List.of("fast"));
            var lease = journal.claim("writer",30000);
            var snapshots = seed(journal,lease);
            var baselines = Map.of(a.id,snapshots.get(a.id).baseline,b.id,snapshots.get(b.id).baseline);
            var delete = update();
            delete.operation = Change.Operation.DELETE;
            delete.after = null;
            delete.before = List.of(Cell.value("1"),Cell.missing());
            try (var sink = new FanoutDispatcherTest.FaultSink(new JdbcSink(settings))) {
                var group = new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
                group.snapshot(snapshots);
                assertEquals(1,JdbcSinkTest.count(settings,"orders0"));
                journal.collectSnapshots(lease,100);
                journal.append(lease,JdbcSinkTest.transaction(2,delete));
                sink.uncertainCommit=true;
                assertThrows(java.io.IOException.class,()->group.drain(1,
                        r->group.normalize(r,schemas,baselines,(x,y)->false)));
            }
            journal.release(lease);
            var next = journal.claim("replacement",30000);
            try (var sink = JdbcSink.existing(settings)) {
                var group = new DatasetDispatcher(projection,journal,next,Map.of("fast",sink),()->{});
                group.snapshot(snapshots);
                assertEquals(1,group.drain(1,r->group.normalize(r,schemas,baselines,(x,y)->false)));
                try (var connection = DriverManager.getConnection(settings.url);
                     var stmt = connection.createStatement();
                     var result = stmt.executeQuery("""
                             SELECT "_rm_source" FROM "sales_replica"."orders0" """)) {
                    assertTrue(result.next());
                    assertEquals(b.name,Codec.decode(result.getString(1),SourceSelection.class).table());
                    assertFalse(result.next());
                }
                delete.tableId = b.id;
                journal.append(next,JdbcSinkTest.transaction(3,delete));
                assertEquals(1,group.drain(1,r->group.normalize(r,schemas,baselines,(x,y)->false)));
                assertEquals(0,JdbcSinkTest.count(settings,"orders0"));
                assertEquals(0L,journal.status().get("identityBytes"));
                journal.append(next,JdbcSinkTest.transaction(4,delete));
                var failure = assertThrows(IllegalStateException.class,()->group.drain(1,
                        r->group.normalize(r,schemas,baselines,(x,y)->false)));
                assertEquals("ROUTE_INDEX_MISSING",failure.getMessage());
                assertEquals(2,sink.checkpoint().sequence);
            }
        }
    }

    @Test void denyUnprovenCaptureAndIncompatibleTargetBeforeDelivery() throws Exception {
        db.directory = directory;
        var settings = db.target("fast");
        var target = target("fast","H2",settings.url);
        var p = projection(MergeMode.KEYED_MERGE,"fast");
        var route = config.datasetRouting;
        var role = io.github.rivomesh.api.ConnectorCapability.Role.SOURCE;
        route.checkCapture(io.github.rivomesh.platform.ReplicationDirectory.profiles("MYSQL",role),false);
        for (String id : List.of("POSTGRESQL","IBM_DB2","PARQUET"))
            assertThrows(IllegalArgumentException.class,()->route.checkCapture(
                    io.github.rivomesh.platform.ReplicationDirectory.profiles(id,role),false));
        target.existingForeignKeys = true;
        assertThrows(IllegalArgumentException.class,()->route.validate(config));
        target.existingForeignKeys = false;
        target.setProductId("PARQUET");
        assertThrows(IllegalArgumentException.class,()->route.validate(config));
        settings.requireNewTables = true;
        try (var conn = DriverManager.getConnection(settings.url); var stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA \"sales_replica\"");
            stmt.execute("CREATE TABLE \"sales_replica\".\"orders0\" (id INT PRIMARY KEY)");
        }
        try (var sink = new JdbcSink(settings)) {
            sink.activate(1);
            assertEquals("ROUTE_TARGET_ALREADY_EXISTS",assertThrows(IllegalStateException.class,
                    ()->sink.prepare(1,p.tables("fast").getFirst())).getMessage());
        }
    }
}
