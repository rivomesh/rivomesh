package io.github.rivomesh.platform;

import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class AuditStoreTest {
    @TempDir Path directory;
    static AuditStore.Event event(){AuditStore.Event value=new AuditStore.Event();value.kind="TEST";value.status="OK";return value;}
    @Test void committedEventsSurviveRestartAndRetriesDoNotDuplicate()throws Exception{
        AuditStore.Event first=event();
        try(AuditStore store=new AuditStore(directory,1000)){store.append(first);store.append(first);assertEquals(1L,store.page(0,0,10).get("lastSequence"));first.status="CHANGED";assertThrows(AuditStore.Unavailable.class,()->store.append(first));}
        try(AuditStore store=new AuditStore(directory,1000)){Map<String,Object> page=store.page(0,0,10);assertEquals(1,((List<?>)page.get("events")).size());assertEquals(1L,page.get("lastSequence"));}
    }
    @Test void retentionHasAnExplicitAnchorAndExpiredCursorsNeverSkipSilently()throws Exception{
        try(AuditStore store=new AuditStore(directory,3)){
            for(int i=0;i<5;i++)store.append(event());Map<String,Object> page=store.page(0,0,2);assertEquals(2L,page.get("anchorSequence"));assertEquals(4L,page.get("next"));assertEquals(5L,page.get("through"));
            List<?> rows=(List<?>)page.get("events");assertEquals(page.get("anchorHash"),((Map<?,?>)rows.get(0)).get("previousHash"));
            assertThrows(TaskService.Conflict.class,()->store.page(1,5,2));assertEquals(1,((List<?>)store.page(4,5,2).get("events")).size());
            store.append(event());Map<String,Object> oldWindow=store.page(4,5,2);assertNull(oldWindow.get("next"));assertEquals(5L,oldWindow.get("through"));
        }
        try(AuditStore reopened=new AuditStore(directory,3)){assertEquals(3L,reopened.page(0,0,3).get("anchorSequence"));}
    }
    @Test void anOlderDatabaseBuildsItsTimeIndexWithoutChangingTheAuditChain() throws Exception {
        String originalHash;
        try (var store = new AuditStore(directory, 3)) {
            for (String at : List.of("2024-01-02T00:00:00Z", "2024-01-01T00:00:00Z")) {
                var item = event();
                item.at = at;
                store.append(item);
            }
            originalHash = (String) store.page(0, 0, 10).get("throughHash");
        }
        try (var connection = open(); var sql = connection.createStatement()) {
            sql.execute("DROP TABLE rm_audit_time");
        }
        try (var store = new AuditStore(directory, 3)) {
            var first = store.auditTimeline(null, 1, Map.of());
            assertEquals("2024-01-02T00:00:00Z", ((Map<?,?>)((List<?>)first.get("events")).getFirst()).get("at"));
            assertEquals(originalHash, store.page(0, 0, 10).get("throughHash"));
            store.append(event());
            store.append(event());
            var older = store.auditTimeline((String)first.get("next"), 1, Map.of());
            assertEquals(true, older.get("retentionAdvanced"));
            assertEquals("2024-01-01T00:00:00Z", ((Map<?,?>)((List<?>)older.get("events")).getFirst()).get("at"));
        }
    }

    @Test void typedPagesIncludeFailedWritesAndOverlappingExecutionsAcrossRestart() throws Exception {
        var changes = Map.of("type", "WORKSPACE_CHANGE");
        var executions = Map.of("type", "SQL_EXECUTION");
        var denied = event();
        denied.kind = "HTTP_END";
        denied.action = "PROPOSE_WORKSPACE_WRITE";
        denied.httpStatus = 403;
        var finished = event();
        finished.kind = "WORKSPACE_WRITE_FINISHED";
        finished.sql = WorkspaceSqlAudit.start("UPDATE t SET i=1", "r", "user", "member")
                .finished("OK", 0, null, 1L, false, null);
        try (var store = new AuditStore(directory, 3)) {
            store.append(denied);
            store.append(event());
            store.append(finished);
            var page = store.auditTimeline(null, 1, changes);
            assertEquals(finished.id, firstId(page));
            assertEquals(denied.id, firstId(store.auditTimeline((String) page.get("next"), 1, changes)));
            assertEquals(finished.id, firstId(store.auditTimeline(null, 1, executions)));
        }
        try (var store = new AuditStore(directory, 3)) {
            assertEquals(2, ((List<?>) store.auditTimeline(null, 10, changes).get("events")).size());
            assertEquals(finished.id, firstId(store.auditTimeline(null, 1, executions)));
            store.append(event());
            assertNull(store.auditTimeline(null, 1, changes).get("next"));
            store.append(event());
            store.append(event());
            assertEquals(List.of(), store.auditTimeline(null, 1, executions).get("events"));
        }
    }

    private static Object firstId(Map<String,Object> page) {
        return ((Map<?,?>) ((List<?>) page.get("events")).getFirst()).get("id");
    }

    @Test void changedContentBlocksReopen()throws Exception{
        try(AuditStore store=new AuditStore(directory,1000)){store.append(event());}
        try(Connection connection=open();Statement sql=connection.createStatement()){sql.executeUpdate("UPDATE rm_audit_event SET payload=REPLACE(payload,'TEST','OTHER')");}
        assertThrows(AuditStore.Unavailable.class,()->new AuditStore(directory,1000));
    }
    @Test void missingCommittedTailBlocksReopen()throws Exception{
        try(AuditStore store=new AuditStore(directory,1000)){store.append(event());store.append(event());}
        try(Connection connection=open();Statement sql=connection.createStatement()){sql.executeUpdate("DELETE FROM rm_audit_event WHERE event_seq=2");}
        assertThrows(AuditStore.Unavailable.class,()->new AuditStore(directory,1000));
    }
    @Test void retainedChainIsVerifiedAcrossPageBoundaries() throws Exception {
        try (var store = new AuditStore(directory, 513)) {
            for (int i = 0; i < 520; i++) store.append(event());
        }
        try (var reopened = new AuditStore(directory, 513)) {
            var page = reopened.page(0, 0, 1);
            assertEquals(7L, page.get("anchorSequence"));
            assertEquals(520L, page.get("lastSequence"));
        }
        try (var connection = open(); var sql = connection.createStatement()) {
            assertEquals(1, sql.executeUpdate("DELETE FROM rm_audit_event WHERE event_seq = 264"));
        }
        assertThrows(AuditStore.Unavailable.class, () -> new AuditStore(directory, 513));
    }
    @Test void startupRejectsEventsBeforeTheRetentionAnchor() throws Exception {
        try (var store = new AuditStore(directory, 1)) {
            store.append(event());
            store.append(event());
        }
        try (var connection = open(); var sql = connection.createStatement()) {
            assertEquals(1, sql.executeUpdate("""
                    INSERT INTO rm_audit_event VALUES (-9223372036854775808, 'unexpected', '', '', '')
                    """));
        }
        assertThrows(AuditStore.Unavailable.class, () -> new AuditStore(directory, 1));
    }
    @Test void concurrentAppendsRemainContiguousAndPagesHaveFixedUpperBounds()throws Exception{
        try(AuditStore store=new AuditStore(directory,1000)){
            ExecutorService writers=Executors.newFixedThreadPool(4);try{List<Future<?>> jobs=new ArrayList<>();for(int i=0;i<40;i++)jobs.add(writers.submit(()->{store.append(event());return null;}));for(Future<?> job:jobs)job.get();}finally{writers.shutdownNow();}
            Map<String,Object> page=store.page(0,0,7);long through=((Number)page.get("through")).longValue();store.append(event());int count=((List<?>)page.get("events")).size();while(page.get("next")!=null){page=store.page(((Number)page.get("next")).longValue(),through,7);count+=((List<?>)page.get("events")).size();}assertEquals(40,count);
        }
    }
    Connection open()throws Exception{return DriverManager.getConnection("jdbc:h2:file:"+directory.resolve("audit/events").toAbsolutePath()+";DB_CLOSE_ON_EXIT=FALSE;WRITE_DELAY=0","sa","");}
}
