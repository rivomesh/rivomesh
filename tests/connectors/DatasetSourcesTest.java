package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.routing.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import static io.github.rivomesh.cdc.DatasetDeliveryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class DatasetSourcesTest {
    @TempDir Path dir;

    /** Two independent cursors with deliberately identical local table ids and transaction ids. */
    static final class Reader implements SourceAdapter {
        final TableSchema source = table("orders");
        final String member;
        final int baseline;
        boolean offline;
        Receiver receiver;
        SourcePosition resumed;
        Reader(String member,int baseline) { this.member=member; this.baseline=baseline; }
        public String type() { return "MYSQL"; }
        public List<TableSchema> discover() { return List.of(source); }
        SourcePosition at(int n) { return new SourcePosition(1,type(),member,Map.of("index",""+n)); }
        public SourcePosition position() { return at(0); }
        public Snapshot snapshot(TableSchema table) {
            assertSame(source,table);
            return Snapshot.materialized(at(baseline),List.of(row(1,baseline)));
        }
        public Stream stream(SourcePosition position, Receiver receiver) {
            this.receiver=receiver;
            resumed=position;
            return new Stream() {
                public void check() throws IOException { if (offline) throw new IOException("offline"); }
                public void close() { Reader.this.receiver=null; }
            };
        }
        void emit(int n) throws Exception {
            var change = new Change();
            change.tableId=source.id;
            change.operation=Change.Operation.INSERT;
            change.eventId="insert";
            change.after=row(n+1,0);
            var tx=JdbcSinkTest.transaction(n,change);
            tx.position=at(n);
            tx.id=""+n;
            receiver.committed(tx);
        }
        public boolean includes(SourcePosition pos,String tx) {
            assertEquals(member,pos.getSourceId());
            return Integer.parseInt(pos.getPayload().get("index"))>=Integer.parseInt(tx);
        }
        public void validateFailover(SourcePosition pos,List<SourcePosition> dependencies) {
            assertEquals(member,pos.getSourceId());
            assertEquals(List.of(at(baseline)),dependencies);
        }
        public void checkTopology(SourcePosition pos,List<SourcePosition> dependencies) { validateFailover(pos,dependencies); }
        public void requireSeparateDatabase(String driver,String url,String user,String password) { throw new AssertionError(); }
        public void close() { assertNull(receiver); }
    }

    @Test void twoReadersResumeIndependentlyAfterGroupPauseAndLeaseTakeover() throws Exception {
        var fixture = new DatasetDeliveryTest();
        fixture.db.directory=dir;
        var settings=fixture.db.target("fast");
        fixture.target("fast","H2",settings.url);
        var config=fixture.config;
        config.pipelineId="pipeline";
        config.source.clusterId="east";
        var inputs=List.of("east","west").stream().map(id ->
                new LogicalDataset.SourceSelection(id,"sales","","orders")).toList();
        var logical=new LogicalDataset("orders",inputs,LogicalDataset.MergeMode.KEYED_MERGE,
                LogicalDataset.Distribution.SINGLE,null);
        var location=new TargetLayout.Location("fast","","sales_replica","orders","");
        config.datasetRouting=new DatasetRouting(1,logical,List.of(new TargetLayout.Binding(List.of(),location)),null,null);
        var east=new Reader("east",0);
        var west=new Reader("west",1);
        Map<String,DatasetSources.Factory> readers=Map.of("east",g->east,"west",g->west);
        var snapshots=new HashMap<String,Journal.SnapshotState>();
        var baselines=new HashMap<String,SourcePosition>();
        var tables=new HashMap<String,TableSchema>();
        try (var journal=new JdbcJournal(fixture.db.journal())) {
            journal.initialize(config.fingerprint(),"generation",List.of("fast"));
            var first=journal.claim("one",30000);
            try (var sources=new DatasetSources(config,readers,"generation"); var sink=new JdbcSink(settings)) {
                sources.discover().forEach(t->tables.put(t.id,t));
                assertEquals(2,tables.size());
                journal.baseline(first,sources.position());
                try (var capture=sources.stream(journal.captured(),tx->journal.append(first,tx))) {
                    for (var table : tables.values()) try (var rows=sources.snapshot(table)) {
                        var state=journal.beginSnapshot(first,"source",table,rows.baseline());
                        journal.appendSnapshot(first,state,0,rows.next(10));
                        journal.finishSnapshot(first,state);
                        snapshots.put(table.id,journal.snapshot("source",table.id));
                        baselines.put(table.id,rows.baseline());
                    }
                    var plan=config.datasetRouting.compile(config,tables.values());
                    var group=new DatasetDispatcher(plan,journal,first,Map.of("fast",sink),capture::check);
                    group.snapshot(snapshots);
                    east.emit(1);
                    west.emit(1); // Included only in the west snapshot.
                    east.emit(2);
                    var stats = DatasetDiagnostics.summary(config,journal,3);
                    assertEquals(Map.of("east",2L,"west",1L),stats.get("pendingBySource"));
                    assertFalse(Codec.encode(stats).contains("orders"));
                    west.offline=true;
                    assertThrows(IOException.class,()->group.drain(10,r->group.normalize(r,tables,baselines,sources::includes)));
                    assertThrows(IllegalStateException.class,()->east.emit(3));
                    assertEquals(0,sink.checkpoint().sequence);
                }
            }
            journal.release(first);
            var next=journal.claim("two",30000);
            west.offline=false;
            try (var sources=new DatasetSources(config,readers,"generation"); var sink=JdbcSink.existing(settings)) {
                sources.validateFailover(journal.captured(),List.copyOf(baselines.values()));
                var plan=config.datasetRouting.compile(config,sources.discover());
                try (var capture=sources.stream(journal.captured(),tx->journal.append(next,tx))) {
                    assertEquals(east.at(2),east.resumed);
                    assertEquals(west.at(1),west.resumed);
                    var group=new DatasetDispatcher(plan,journal,next,Map.of("fast",sink),capture::check);
                    group.snapshot(snapshots);
                    assertThrows(IllegalStateException.class,()->sink.activate(first.epoch));
                    west.emit(1);
                    west.emit(2);
                    assertEquals(4,group.drain(10,r->group.normalize(r,tables,baselines,sources::includes)));
                    assertEquals(5,JdbcSinkTest.count(settings,"orders"));
                    assertEquals(4,sink.checkpoint().sequence);
                    west.emit(3);
                    journal.pause(next,"fast","ROUTE_NO_MATCH");
                    var blocked=DatasetDiagnostics.summary(config,journal,5);
                    assertEquals("5",blocked.get("blockedAt"));
                    assertEquals(Map.of("east",0L,"west",1L),blocked.get("pendingBySource"));
                }
            }
        }
    }
}
