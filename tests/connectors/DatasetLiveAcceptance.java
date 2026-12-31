package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.routing.*;
import io.github.rivomesh.cdc.routing.DatasetDiscovery.Mode;
import io.github.rivomesh.cdc.routing.LogicalDataset.*;
import io.github.rivomesh.cdc.routing.TargetLayout.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import java.util.*;
import static io.github.rivomesh.cdc.DatasetDeliveryTest.*;
import static org.junit.jupiter.api.Assertions.*;

import io.github.rivomesh.PipelineEngine;
import io.github.rivomesh.platform.DatasetConnectionFixture;
import java.sql.DriverManager;
import java.util.concurrent.*;

/** Run only via the isolated, loopback fixture. No credentials or addresses from saved tasks. */
@org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named="RM026_PG_PASSWORD",matches=".+")
class DatasetLiveAcceptance {
    @TempDir Path dir;
    final DatasetEvolutionTest fixture = new DatasetEvolutionTest();
    final List<TableSchema> tables = fixture.tables;
    private final String secret = Objects.requireNonNull(System.getenv("RM026_PG_PASSWORD"));

    private PipelineConfig version(int revision,int buckets,int inputs) {
        fixture.dir=dir;
        var config=fixture.version(revision,buckets,inputs);
        var target=config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        target.username="postgres";
        target.password=secret;
        target.metadataSchema="receipts"+revision;
        target.url="jdbc:postgresql://127.0.0.1:"+Integer.parseInt(System.getenv("RM026_PG_PORT"))+"/postgres";
        String namespace="ods"+revision;
        target.mappings.put("sales",namespace);
        var route=config.datasetRouting;
        var outputs=route.bindings().stream().map(b->new Binding(b.path(),
                new Location("fast","",namespace,b.location().object(),""))).toList();
        config.datasetRouting=new DatasetRouting(revision,route.dataset(),outputs,null,null);
        config.journal.path=dir.resolve("state"+revision).toString();
        config.validate();
        return config;
    }

    private PipelineConfig reader(String id) {
        var config=version(4,2,2);
        config.datasetRouting=null;
        config.source.username="root";
        config.source.password=secret;
        config.source.clusterId=id;
        config.source.port=Integer.parseInt(System.getenv("RM026_"+id+"_PORT"));
        config.validate();
        return config;
    }

    @Test void realDualBinlogAndSnapshot() throws Exception {
        var east=reader("east");
        var west=reader("west");
        var config=reader("east");
        var inputs=List.of("east","west").stream().map(id->new SourceSelection(id,"sales","","orders")).toList();
        var layout=new LogicalDataset("orders",inputs,MergeMode.KEYED_MERGE,Distribution.SHARDED,
                new RuleCompiler.Definition("MODULO",1,Codec.JSON.valueToTree(Map.of("field","tenant","buckets",2))));
        var bindings=List.of("0","1").stream().map(i->new Binding(List.of(i),
                new Location("fast","","ods4","orders"+i,""))).toList();
        config.datasetRouting=new DatasetRouting(1,layout,bindings,null,null);
        config.sourceTables=Map.of("sales",List.of("orders"));
        config=DatasetConnectionFixture.bind(dir,config,west);
        config.validate();
        var target=config.targets.getFirst();
        try (var pool=Executors.newSingleThreadExecutor();
             var engine=new PipelineEngine(config);
             var db=DriverManager.getConnection(target.url,target.username,target.password)) {
            var running=pool.submit(()->{engine.run();return 0;});
            try {
                await(running,db,"SELECT count(*) FROM ods4.orders0",2);
                apply(east,"UPDATE sales.orders SET tenant=1,id=3 WHERE id=1");
                await(running,db,"SELECT count(*) FROM ods4.orders1 WHERE id=3",1);
                apply(west,"DELETE FROM sales.orders WHERE id=1");
                await(running,db,"SELECT count(*) FROM ods4.orders0",0);
                apply(west,"INSERT INTO sales.orders VALUES(2,0)");
                await(running,db,"SELECT count(*) FROM ods4.orders0 WHERE id=2",1);
                // The destination commit can be visible before its journal acknowledgement.
                try (var journal=new JdbcJournal(config.existingJournalSettings())) {
                    for (int i=0;i<100;i++) {
                        long head=(long)journal.status().get("lastSequence");
                        if (head>=3 && journal.subscriptions().getFirst().acknowledged==head) break;
                        Thread.sleep(100);
                    }
                    assertTrue(journal.subscriptions().getFirst().acknowledged>=3);
                }
            } finally {
                engine.close();
                running.get(30,TimeUnit.SECONDS);
            }
            try (var journal=new JdbcJournal(config.existingJournalSettings())) {
                var report=DatasetDiagnostics.inspect(config,journal);
                assertEquals(0L,report.get("snapshotDifference"));
                assertEquals(0L,report.get("pending"));
                assertEquals(2,((Map<?,?>)report.get("snapshotByShard")).size());
                assertEquals(2,((Map<?,?>)report.get("shardPaths")).size());
            }
        }
    }

    private void apply(PipelineConfig config,String sql) throws Exception {
        var source=config.source;
        try (var connection=DriverManager.getConnection("jdbc:mysql://127.0.0.1:"+source.port+"/sales?"+source.jdbcOptions,
                source.username,source.password);var stmt=connection.createStatement()) {
            assertEquals(1,stmt.executeUpdate(sql));
        }
    }

    private static void await(Future<?> running,java.sql.Connection db,String sql,int expected) throws Exception {
        for (int i=0;i<200;i++) {
            if (running.isDone()) {running.get();fail("worker stopped");}
            try (var stmt=db.createStatement(); var rows=stmt.executeQuery(sql)) {
                if (rows.next()&&rows.getInt(1)==expected)return;
            } catch (java.sql.SQLException missing) {
                if (!Set.of("42P01","3F000").contains(missing.getSQLState()))throw missing;
            }
            Thread.sleep(150);
        }
        fail("timed out waiting for "+sql);
    }

    private JdbcJournal build(PipelineConfig config) throws Exception {
        var db=new FanoutDispatcherTest();
        db.directory=dir;
        var settings=db.journal();
        settings.pipelineId=config.pipelineId;
        var journal=new JdbcJournal(settings);
        journal.initialize(config.fingerprint(),"generation",List.of("fast"));
        var lease=journal.claim("test",60000);
        var inputs=tables.subList(0,config.datasetRouting.dataset().inputs().size());
        var projection=config.datasetRouting.compile(config,inputs);
        var states=new HashMap<String,Journal.SnapshotState>();
        var cursor=new JournalTest().transaction(1).position;
        journal.baseline(lease,cursor);
        for (var table : inputs) {
            journal.saveSchema(lease,table);
            var state=journal.beginSnapshot(lease,"source",table,cursor);
            journal.appendSnapshot(lease,state,0,List.of(row(1,0),row(2,1),row(3,2)));
            journal.finishSnapshot(lease,state);
            states.put(table.id,journal.snapshot("source",table.id));
        }
        try (var sink=new JdbcSink(config.targetSettings(config.targets.getFirst(),"generation"))) {
            var group=new DatasetDispatcher(projection,journal,lease,Map.of("fast",sink),()->{});
            group.snapshot(states);
            var change=new DatasetDeliveryTest().update();
            change.after=row(4,5);
            journal.append(lease,JdbcSinkTest.transaction(2,change));
            var schemas=new HashMap<String,TableSchema>();
            var baselines=new HashMap<String,io.github.rivomesh.api.SourcePosition>();
            for (var table : inputs) { schemas.put(table.id,table); baselines.put(table.id,cursor); }
            group.drain(1,r->group.normalize(r,schemas,baselines,(x,y)->false));
        }
        journal.release(lease);
        journal.pausePipeline(config.fingerprint());
        return journal;
    }

    @Test void mergedSnapshotAndShardMoveToMysql() throws Exception {
        var config=version(5,2,2);
        var target=config.targets.getFirst();
        target.setProductId("MYSQL");
        target.username="root";
        target.url="jdbc:mysql://127.0.0.1:"+Integer.parseInt(System.getenv("RM026_sink_PORT"))
                +"/?useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=3000&socketTimeout=10000";
        config.validate();
        try (var journal=build(config);
             var db=DriverManager.getConnection(target.url,target.username,target.password);
             var stmt=db.createStatement();
             var rows=stmt.executeQuery("""
                     SELECT count(*), count(distinct _rm_source), sum(id), sum(bucket <> MOD(tenant,2))
                     FROM (SELECT *, 0 bucket FROM ods5.orders0 UNION ALL SELECT *, 1 bucket FROM ods5.orders1) x
                     """)) {
            assertTrue(rows.next());
            assertEquals(6,rows.getLong(1));
            assertEquals(2,rows.getLong(2));
            assertEquals(15,rows.getLong(3));
            assertEquals(0,rows.getLong(4));
            assertEquals(1,journal.subscriptions().getFirst().acknowledged);
        }
    }

    @Test void backfillExpandThenShrinkWithAtomicPublicationAndOldPlanReplay() throws Exception {
        var v1=version(1,2,2);
        var v2=version(2,3,3);
        var discovery=new DatasetDiscovery("source","sales","",Mode.NUMBERED,"orders_",0,2).preview(v1,tables);
        assertEquals(discovery.proposal().dataset().inputs(),v2.datasetRouting.dataset().inputs());
        var v3=version(3,2,3);
        var old=v1.datasetRouting.compile(v1,tables.subList(0,2));
        try (var first=build(v1);var second=build(v2);var third=build(v3);
             var registry=DriverManager.getConnection("jdbc:h2:mem:bindings"+UUID.randomUUID());
             var statement=registry.createStatement()) {
            statement.execute("CREATE TABLE active (version VARCHAR(64) PRIMARY KEY)");
            statement.execute("INSERT INTO active VALUES ('"+v1.fingerprint()+"')");
            registry.setAutoCommit(false);
            DatasetCutover.Publication publish=(a,b)->{
                try (var change=registry.prepareStatement("UPDATE active SET version=? WHERE version=?")) {
                    change.setString(1,b.fingerprint());
                    change.setString(2,a.fingerprint());
                    if(change.executeUpdate()!=1)throw new IllegalStateException("BINDING_CHANGED");
                }
            };
            assertThrows(java.io.IOException.class,()->DatasetCutover.publish(v1,first,v2,second,(a,b)->{
                publish.compareAndSet(a,b);
                registry.rollback();
                throw new java.io.IOException("publication interrupted");
            }));
            DatasetCutover.Publication commit=(a,b)->{publish.compareAndSet(a,b);registry.commit();};
            var expanded=DatasetCutover.publish(v1,first,v2,second,commit);
            assertEquals(9,expanded.rows());
            assertEquals(1,expanded.sequence());
            assertEquals(9,DatasetCutover.publish(v2,second,v3,third,commit).rows());
            assertEquals(old.reference(),v1.datasetRouting.compile(v1,first.schemas()).reference());
            assertEquals("orders0",old.project(tables.getFirst().id,row(3,2),"test",Change.Operation.INSERT)
                    .output().location().object());
            assertEquals(1,first.subscriptions().getFirst().acknowledged);
            try (var db=third.connect();var delete=db.prepareStatement(
                    "DELETE FROM "+third.table("snapshot_ack")+" WHERE pipeline_id=? AND table_id=?")) {
                delete.setString(1,v3.pipelineId);
                delete.setString(2,tables.getLast().id);
                assertEquals(1,delete.executeUpdate());
            }
            assertEquals("ROUTE_CUTOVER_RECEIPT_CHANGED",assertThrows(IllegalStateException.class,()->
                    DatasetCutover.publish(v2,second,v3,third,(a,b)->fail("missing snapshot receipt"))).getMessage());
            try (var result=statement.executeQuery("SELECT version FROM active")) {
                assertTrue(result.next());
                assertEquals(v3.fingerprint(),result.getString(1));
            }
        }
    }
}
