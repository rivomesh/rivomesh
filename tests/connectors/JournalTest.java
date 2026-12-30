package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Main;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Participant;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Session;
import io.github.rivomesh.GaussDbDdlBatch.ColumnChange;
import java.lang.reflect.Proxy;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.recovery.GaussCnGapPlan;
import io.github.rivomesh.recovery.GaussKeylessRiskPlan;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class JournalTest {
    @TempDir Path directory;
    JdbcJournal.Settings settings(){JdbcJournal.Settings s=new JdbcJournal.Settings();s.driver="org.h2.Driver";s.url="jdbc:h2:file:"+directory.resolve("journal")+";WRITE_DELAY=0;LOCK_TIMEOUT=3000";s.pipelineId="pipeline";return s;}
    SourceTransaction transaction(int ordinal){
        SourceTransaction tx=new SourceTransaction();tx.id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:"+ordinal;tx.streamGeneration="generation";
        Map<String,String> position=new TreeMap<>();position.put("gtidSet","aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-"+ordinal);
        tx.position=new SourcePosition(1,"MYSQL","source",position);
        Change change=new Change();change.eventId=tx.id+":0";change.tableId="table";change.operation=Change.Operation.INSERT;
        change.after=Arrays.asList(Cell.value("18446744073709551615"),Cell.value("12345678901234567890.123456789"),Cell.value(null),Cell.missing(),Cell.value("{\"large\":18446744073709551615}"));tx.changes.add(change);return tx;
    }
    void initialize(JdbcJournal journal)throws Exception{journal.initialize(Codec.sha256("config"),"generation",Arrays.asList("fast","slow"));}
    TableSchema schema(){TableSchema schema=new TableSchema();schema.id="table";schema.database="db";schema.name="items";TableSchema.Column column=new TableSchema.Column();column.name="value";column.type=TableSchema.Type.STRING;schema.columns.add(column);return schema;}

    @Test void historicalReceiptProbeClosesBeforeReplayAndRejectsPartialBatches() throws Exception {
        var member = new ColumnChange(null,schema(),schema());
        var receipts = new ArrayDeque<Boolean>();
        var calls = new ArrayList<String>();
        try (var remote = DriverManager.getConnection("jdbc:h2:mem:")) {
            var participant = (Participant) Proxy.newProxyInstance(Participant.class.getClassLoader(),
                    new Class<?>[]{Participant.class}, (proxy,method,args) -> {
                calls.add(method.getName());
                return switch (method.getName()) {
                    case "connection" -> remote;
                    case "alreadyApplied" -> receipts.remove();
                    case "verifyDeadline", "rollback", "close" -> null;
                    default -> throw new AssertionError(method);
                };
            });
            var journal = (Session) Proxy.newProxyInstance(Session.class.getClassLoader(),
                    new Class<?>[]{Session.class}, (proxy,method,args) -> switch (method.getName()) {
                case "openParticipant" -> participant;
                case "connection" -> null;
                default -> throw new AssertionError(method);
            });
            for (boolean done : List.of(false,true)) {
                receipts.addAll(List.of(done,done));
                assertEquals(done,JdbcGaussDdlReplay.inspectReceipts(journal,null,"generation",List.of(member,member)));
                assertEquals(List.of("connection","alreadyApplied","alreadyApplied","verifyDeadline","rollback","close"),calls);
                calls.clear();
            }
            receipts.addAll(List.of(true,false));
            var failure = assertThrows(IllegalStateException.class,() ->
                    JdbcGaussDdlReplay.inspectReceipts(journal,null,"generation",List.of(member,member)));
            assertEquals("GAUSSDB_DDL_TARGET_CUT_CHANGED",failure.getMessage());
            assertEquals("close",calls.get(calls.size()-1));
        }
    }

    @Test void emptyCoordinatorCheckpointSurvivesRestartBeforeNextDataCommit()throws Exception{
        var checkpoint=transaction(1);
        checkpoint.changes.clear();
        checkpoint.position=new SourcePosition(1,"GAUSSDB","source",Map.of("csn","31107745111"));
        try(var journal=new JdbcJournal(settings())){
            initialize(journal);
            var lease=journal.claim("owner",30000);
            assertEquals(1,journal.append(lease,checkpoint));
            assertEquals(checkpoint.position,journal.captured());
            journal.release(lease);
        }
        try(var journal=new JdbcJournal(settings())){
            initialize(journal);
            assertEquals(checkpoint.position,journal.captured());
            var lease=journal.claim("owner",30000);
            var next=transaction(2);
            next.position=new SourcePosition(1,"GAUSSDB","source",Map.of("csn","31107745158"));
            assertEquals(2,journal.append(lease,next));
            assertEquals(next.position,journal.captured());
        }
    }

    @Test void unsupportedPositionVersionCannotAdvanceAnExistingJournal()throws Exception{
        try(var journal=new JdbcJournal(settings())){
            initialize(journal);
            var lease=journal.claim("owner",30000);
            var original=transaction(1);
            assertEquals(1,journal.append(lease,original));
            var next=transaction(2);
            next.position=new SourcePosition(2,"MYSQL","source",next.position.getPayload());
            assertEquals("SOURCE_POSITION_VERSION_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class,()->journal.append(lease,next)).getMessage());
            assertEquals(original.position,journal.captured());
            assertEquals(List.of(1L),journal.read("fast",10).stream().map(record->record.sequence).toList());
        }
    }

    @Test void durableFanoutNeverCollectsAnOfflineSubscribersHistory()throws Exception{
        JdbcJournal.Settings settings=settings();
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("first-owner",30000);
            assertEquals(1,journal.append(lease,transaction(1)));assertEquals(2,journal.append(lease,transaction(2)));
            assertThrows(IllegalStateException.class,()->journal.acknowledge(lease,"fast",2));
            journal.acknowledge(lease,"fast",1);journal.acknowledge(lease,"fast",2);journal.pause(lease,"slow","SQL_ERROR");
            assertTrue(journal.read("slow",10).isEmpty());assertEquals(0,journal.collect(lease,100));
            assertThrows(IllegalStateException.class,()->journal.resume("slow",0));journal.resume("slow",1);journal.resume("slow",1);
            List<Journal.Record> pending=journal.read("slow",10);assertEquals(2,pending.size());
            assertTrue(pending.get(0).transaction.changes.get(0).after.get(2).present);assertNull(pending.get(0).transaction.changes.get(0).after.get(2).value);
            assertFalse(pending.get(0).transaction.changes.get(0).after.get(3).present);
            assertEquals("12345678901234567890.123456789",pending.get(0).transaction.changes.get(0).after.get(1).value);
            journal.acknowledge(lease,"slow",1);assertEquals(1,journal.collect(lease,100));
            assertEquals(1,journal.append(lease,transaction(1)),"GC must not permit transaction replay to create a second log entry");
            SourceTransaction changed=transaction(1);changed.changes.get(0).after.set(0,Cell.value("different"));assertThrows(IllegalStateException.class,()->journal.append(lease,changed));
            journal.release(lease);
        }
        try(JdbcJournal restored=new JdbcJournal(settings)){
            initialize(restored);Journal.Lease lease=restored.claim("second-owner",30000);
            assertEquals(transaction(2).position,restored.captured());assertEquals(2,restored.read("slow",1).get(0).sequence);
            restored.acknowledge(lease,"slow",2);assertEquals(1,restored.collect(lease,100));assertEquals(0,((Number)restored.status().get("pendingBytes")).longValue());
        }
    }
    @Test void changingAnExistingLocalNamespaceCannotInitializeAnEmptyCheckpoint() throws Exception {
        JdbcJournal.Settings original = settings();
        original.namespace = "rivomesh_v3";
        try (var journal = new JdbcJournal(original)) {
            initialize(journal);
            var lease = journal.claim("before", 30000);
            journal.append(lease, transaction(1));
            journal.acknowledge(lease, "fast", 1);
            journal.release(lease);
        }

        JdbcJournal.Settings moved = settings();
        moved.namespace = "sync_log";
        try (var journal = new JdbcJournal(moved)) {
            var rejected = assertThrows(IllegalStateException.class, () -> initialize(journal));
            assertEquals("JOURNAL_NAMESPACE_MIGRATION_REQUIRED", rejected.getMessage());
            try (var connection = journal.connect(); var schemas = connection.getMetaData().getSchemas()) {
                while (schemas.next()) assertNotEquals(moved.namespace, schemas.getString("TABLE_SCHEM"));
            }
        }

        JdbcJournal.Settings independent = settings();
        independent.pipelineId = "different";
        independent.namespace = moved.namespace;
        try (var journal = new JdbcJournal(independent)) {
            initialize(journal);
            assertNull(journal.captured());
        }

        try (var journal = new JdbcJournal(original)) {
            initialize(journal);
            assertEquals(transaction(1).position, journal.captured());
            assertEquals(1L, journal.subscriptions().getFirst().acknowledged);
            var lease = journal.claim("after", 30000);
            assertEquals(2L, journal.append(lease, transaction(2)));
        }
    }

    @Test void offlineNamespaceRenameAndRollbackPreserveJournalProgress() throws Exception {
        JdbcJournal.Settings original = settings();
        original.namespace = "rivomesh_v3";
        try (var journal = new JdbcJournal(original)) {
            initialize(journal);
            var lease = journal.claim("before", 30000);
            journal.append(lease, transaction(1));
            journal.acknowledge(lease, "fast", 1);
            journal.release(lease);
        }
        try (var connection = JdbcConnections.open(original.driver, original.url, "", "");
             var ddl = connection.createStatement()) {
            ddl.execute("ALTER SCHEMA \"rivomesh_v3\" RENAME TO \"sync_log\"");
        }

        JdbcJournal.Settings migrated = settings();
        migrated.namespace = "sync_log";
        try (var journal = new JdbcJournal(migrated)) {
            initialize(journal);
            assertEquals("generation", journal.status().get("generation"));
            assertEquals(transaction(1).position, journal.captured());
            assertEquals(1L, journal.subscriptions().getFirst().acknowledged);
            var lease = journal.claim("migrated", 30000);
            assertEquals(2L, journal.append(lease, transaction(2)));
            journal.release(lease);
        }
        try (var connection = JdbcConnections.open(original.driver, original.url, "", "");
             var ddl = connection.createStatement()) {
            ddl.execute("ALTER SCHEMA \"sync_log\" RENAME TO \"rivomesh_v3\"");
        }
        try (var journal = new JdbcJournal(original)) {
            initialize(journal);
            assertEquals("generation", journal.status().get("generation"));
            assertEquals(transaction(2).position, journal.captured());
            assertEquals(2L, journal.read("fast", 1).getFirst().sequence);
        }
    }

    @Test void migrationCommandCopiesTheClosedJournalAndVerifiesItsCheckpoint() throws Exception {
        String yaml = """
                formatVersion: 1
                pipelineId: pipeline
                source:
                  type: MYSQL
                  clusterId: source
                  host: 127.0.0.1
                  username: reader
                  serverId: 41
                databases: [sales]
                journal:
                  mode: LOCAL
                  path: original
                  namespace: rivomesh_v3
                targets:
                  - id: pg
                    product: POSTGRESQL
                    url: jdbc:postgresql://127.0.0.1/sales
                    username: writer
                    metadataSchema: sync_meta
                    mappings: {sales: replica}
                """;
        Path originalFile = Files.writeString(directory.resolve("original.yml"), yaml);
        Path candidateFile = Files.writeString(directory.resolve("candidate.yml"), yaml.replace("path: original", "path: candidate")
                .replace("  namespace: rivomesh_v3\n", ""));
        PipelineConfig original = PipelineConfig.load(originalFile);
        PipelineConfig candidate = PipelineConfig.load(candidateFile);
        original.prepareLocalDirectory();
        JdbcJournal.Settings base = original.journalSettings();
        // Use ordinary embedded mode for JUnit while retaining the same file layout as the Worker.
        base.url = base.url.replace("AUTO_SERVER=TRUE", "AUTO_SERVER=FALSE");
        try (var journal = new JdbcJournal(base)) {
            journal.initialize(original.fingerprint(), "generation", original.subscribers());
            var lease = journal.claim("old-worker", 30000);
            journal.append(lease, transaction(1));
            journal.acknowledge(lease, "pg", 1);
            journal.release(lease);
            assertEquals("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED",
                    assertThrows(IllegalStateException.class, () -> LocalJournalNamespaceMigration.copy(original, candidate)).getMessage());
            assertTrue(Files.notExists(candidate.localDirectory()));
            assertEquals(transaction(1).position, journal.captured());
        }

        try (var journal = new JdbcJournal(base); var connection = journal.connect()) {
            JdbcJournal.execute(connection, "UPDATE " + journal.table("job") + " SET next_seq=1");
            JdbcJournal.execute(connection, "UPDATE " + journal.table("subscription") + " SET acknowledged=0");
        }
        assertEquals("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_INVALID",
                assertThrows(IllegalStateException.class, () -> LocalJournalNamespaceMigration.copy(original, candidate)).getMessage());
        assertTrue(Files.notExists(candidate.localDirectory()));
        try (var journal = new JdbcJournal(base); var connection = journal.connect()) {
            JdbcJournal.execute(connection, "UPDATE " + journal.table("job") + " SET next_seq=2");
            JdbcJournal.execute(connection, "UPDATE " + journal.table("subscription") + " SET acknowledged=1");
        }

        try (var journal = new JdbcJournal(base); var connection = journal.connect();
             var ddl = connection.createStatement()) {
            var inventory = H2JournalObjects.catalog(connection, original.journal.namespace);
            for (String table : inventory.tables()) {
                if (table.startsWith("rm_"))
                    ddl.execute("ALTER TABLE " + H2JournalObjects.qualified(original.journal.namespace, table)
                            + " RENAME TO " + H2JournalObjects.quote("rm3_" + table.substring(3)));
            }
            ddl.execute("ALTER INDEX " + H2JournalObjects.qualified(original.journal.namespace, "rm_identity_hash")
                    + " RENAME TO " + H2JournalObjects.quote("rm3_identity_hash"));
            ddl.execute("ALTER TABLE " + H2JournalObjects.qualified(original.journal.namespace, "rm3_job")
                    + " ADD CONSTRAINT RM3_WORKER_EPOCH CHECK (epoch>=0)");
        }
        try (var journal = new JdbcJournal(base)) {
            assertEquals("JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED", assertThrows(IllegalStateException.class,
                    () -> journal.initialize(original.fingerprint(), "generation", original.subscribers())).getMessage());
        }

        Path layoutOnlyFile = Files.writeString(directory.resolve("layout-only.yml"),
                yaml.replace("path: original", "path: layout-only"));
        PipelineConfig layoutOnly = PipelineConfig.load(layoutOnlyFile);
        var layoutOnlyResult = LocalJournalNamespaceMigration.copy(original, layoutOnly);
        assertEquals(layoutOnlyResult.fromNamespace(), layoutOnlyResult.toNamespace());
        assertEquals(1L, layoutOnlyResult.lastSequence());
        var layoutSettings = layoutOnly.existingJournalSettings();
        layoutSettings.url = layoutSettings.url.replace("AUTO_SERVER=TRUE", "AUTO_SERVER=FALSE");
        try (var journal = new JdbcJournal(layoutSettings)) {
            journal.verifyIdentity(layoutOnly.fingerprint(), layoutOnly.subscribers());
        }
        Main.main(new String[]{"migrate-local-journal", originalFile.toString(), candidateFile.toString()});
        JdbcJournal.Settings copied = candidate.existingJournalSettings();
        copied.url = copied.url.replace("AUTO_SERVER=TRUE", "AUTO_SERVER=FALSE");
        try (var journal = new JdbcJournal(copied)) {
            journal.verifyIdentity(candidate.fingerprint(), candidate.subscribers());
            try (var connection = journal.connect()) {
                var inventory = H2JournalObjects.catalog(connection, candidate.journal.namespace);
                assertTrue(inventory.tables().contains("rm_job"));
                assertFalse(inventory.tables().contains("rm3_job"));
                assertEquals("rm_identity", inventory.indexes().get("rm_identity_hash"));
                assertEquals("rm_job", inventory.constraints().get("RM_WORKER_EPOCH"));
            }
            assertEquals("generation", journal.status().get("generation"));
            assertEquals(transaction(1).position, journal.captured());
            assertEquals(1L, journal.subscriptions().getFirst().acknowledged);
            var lease = journal.claim("new-worker", 30000);
            assertEquals(2L, journal.append(lease, transaction(2)));
            journal.release(lease);
        }
        assertEquals("LOCAL_JOURNAL_MIGRATION_PATH_INVALID",
                assertThrows(IllegalArgumentException.class, () -> LocalJournalNamespaceMigration.copy(original, candidate)).getMessage());
        var managed = PipelineConfig.load(Files.writeString(directory.resolve("managed.yml"),
                yaml.replace("  namespace: rivomesh_v3\n", "")));
        String request = "managed-migration";
        try (var journal = JdbcJournal.openForLocalMigration(base)) {
            journal.verifyIdentity(original.fingerprint(), original.subscribers());
            assertEquals(transaction(1).position, journal.captured());
            assertEquals("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED", assertThrows(IllegalStateException.class,
                    () -> LocalJournalNamespaceMigration.migrateManaged(managed, request, () -> {})).getMessage());
        }

        var authorization = new java.util.concurrent.atomic.AtomicInteger();
        assertThrows(SecurityException.class, () -> LocalJournalNamespaceMigration.migrateManaged(managed, request, () -> {
            if (authorization.incrementAndGet() == 3) throw new SecurityException("scope revoked before publication");
        }));
        Path backup = managed.localDirectory().resolve("before-rename-" + request + ".mv.db");
        assertEquals(-1, Files.mismatch(backup, managed.localDirectory().resolve("rivomesh.mv.db")));
        var applied = LocalJournalNamespaceMigration.migrateManaged(managed, request, () -> {});
        assertEquals(Map.of("pg", 1L), applied.acknowledgments());
        assertEquals("rivomesh_v3", applied.fromNamespace());
        assertEquals("sync_log", applied.toNamespace());
        assertEquals(applied, LocalJournalNamespaceMigration.migrateManaged(managed, request, () -> {}));
    }

    @Test void ownerEpochsFenceOldAppendAndAcknowledgmentAfterTakeover()throws Exception{
        JdbcJournal.Settings settings=settings();
        try(JdbcJournal a=new JdbcJournal(settings);JdbcJournal b=new JdbcJournal(settings)){
            initialize(a);initialize(b);assertEquals("UNCLAIMED",a.status().get("captureLeaseState"));
            Journal.Lease old=a.claim("old",30000);
            assertEquals("CLAIMED",b.status().get("captureLeaseState"));
            assertThrows(JdbcJournal.Busy.class,()->b.claim("new",30000));a.append(old,transaction(1));
            try(Connection c=JdbcConnections.open(settings.driver,settings.url,"","");Statement s=c.createStatement()){s.executeUpdate("UPDATE \"sync_log\".\"rm_job\" SET lease_until=0");}
            assertEquals("EXPIRED",a.status().get("captureLeaseState"));
            Journal.Lease next=b.claim("new",30000);assertTrue(next.epoch>old.epoch);
            assertThrows(JdbcJournal.Fenced.class,()->a.append(old,transaction(2)));
            assertThrows(JdbcJournal.Fenced.class,()->a.acknowledge(old,"fast",1));
            a.release(old);b.heartbeat(next,30000);assertEquals(1,b.read("fast",10).size());
            assertEquals("CLAIMED",a.status().get("captureLeaseState"));
        }
    }
    @Test void assignedJournalCannotBeBootstrappedByWorkersOrClaimedWithAnOldPlacement()throws Exception{
        JdbcJournal.Settings enrolled=settings(),stale=settings(),unassigned=settings();
        enrolled.writerAssignment=UUID.randomUUID().toString();enrolled.writerNode="origin";
        stale.writerAssignment=UUID.randomUUID().toString();stale.writerNode="candidate";
        try(JdbcJournal origin=new JdbcJournal(enrolled);JdbcJournal candidate=new JdbcJournal(stale);
            JdbcJournal oldBinary=new JdbcJournal(unassigned)){
            assertThrows(SQLException.class,()->initialize(origin));
            origin.initializeStorage(Codec.sha256("config"),"generation",List.of("fast","slow"));
            initialize(origin);
            assertEquals(7,origin.status().get("dataFormat"));
            assertThrows(JdbcJournal.Fenced.class,()->initialize(candidate));
            assertThrows(JdbcJournal.Fenced.class,()->oldBinary.claim("original-deployment",30000));
            Journal.Lease lease=origin.claim("worker",30000);
            origin.append(lease,transaction(1));
            assertThrows(JdbcJournal.Fenced.class,()->candidate.heartbeat(lease,30000));
            assertThrows(JdbcJournal.Fenced.class,()->candidate.append(lease,transaction(2)));
            assertThrows(JdbcJournal.Fenced.class,oldBinary::pausePipeline);
            assertEquals(transaction(1).position,origin.captured());
        }
    }
    @Test void managedWriterModeFencesTheSameAssignmentInStandaloneModeAndPreservesRecoveryFormats()throws Exception{
        JdbcJournal.Settings managed=settings(),standalone=settings(),unassigned=settings();
        managed.writerAssignment=standalone.writerAssignment=UUID.randomUUID().toString();
        managed.writerNode=standalone.writerNode="origin";managed.managedWriter=true;
        try(JdbcJournal authority=new JdbcJournal(managed);JdbcJournal sameAssignment=new JdbcJournal(standalone);
            JdbcJournal legacy=new JdbcJournal(unassigned)){
            authority.initializeStorage(Codec.sha256("config"),"generation",List.of("fast","slow"));
            initialize(authority);
            assertEquals(11,authority.status().get("dataFormat"));
            assertThrows(JdbcJournal.Fenced.class,()->sameAssignment.claim("standalone",30000));
            assertThrows(JdbcJournal.Fenced.class,()->legacy.claim("legacy",30000));
            assertThrows(JdbcJournal.Fenced.class,()->sameAssignment.initializeStorage(Codec.sha256("config"),"generation",List.of("fast","slow")));
            assertEquals(12,JdbcJournal.withTargetGaps(11));
            assertEquals(13,JdbcJournal.withSourceExclusions(11));
            assertEquals(14,JdbcJournal.withSourceExclusions(12));
            assertTrue(JdbcJournal.hasTargetGaps(14));assertTrue(JdbcJournal.hasSourceExclusions(14));
            assertEquals(List.of(15,16,17,18),List.of(11,12,13,14).stream().map(JdbcJournal::withParkedAdmission).toList());
            assertEquals(18,JdbcJournal.withParkedAdmission(18));
            assertEquals(16,JdbcJournal.withTargetGaps(15));
            assertEquals(17,JdbcJournal.withSourceExclusions(15));
            assertEquals(18,JdbcJournal.withSourceExclusions(16));
            assertEquals(18,JdbcJournal.withTargetGaps(17));
            assertTrue(JdbcJournal.managedWriter(18));assertTrue(JdbcJournal.assignedWriter(18));
            assertEquals(List.of(19,20,21,22),List.of(15,16,17,18).stream().map(JdbcJournal::withWorkerAdmission).toList());
            assertThrows(IllegalStateException.class,()->JdbcJournal.withWorkerAdmission(11));
            assertEquals(20,JdbcJournal.withTargetGaps(19));
            assertEquals(21,JdbcJournal.withSourceExclusions(19));
            assertEquals(22,JdbcJournal.withSourceExclusions(20));
            assertEquals(22,JdbcJournal.withTargetGaps(21));
            assertTrue(JdbcJournal.hasTargetGaps(22));assertTrue(JdbcJournal.hasSourceExclusions(22));
            Journal.Lease granted=authority.claim("origin-worker",30000);
            authority.append(granted,transaction(1));
            assertEquals(transaction(1).position,authority.captured());
        }
    }
    @Test void managedRecipientCannotUseOrdinaryWriterEntryPointsBeforeActivation()throws Exception{
        JdbcJournal.Settings origin=settings(),recipient=settings();
        origin.writerAssignment=UUID.randomUUID().toString();
        origin.writerNode="original";
        origin.managedWriter=true;
        recipient.writerAssignment=UUID.randomUUID().toString();
        recipient.writerNode="candidate";
        recipient.managedWriter=true;
        try(JdbcJournal previous=new JdbcJournal(origin);JdbcJournal incoming=new JdbcJournal(recipient)){
            previous.initializeStorage(Codec.sha256("config"),"generation",List.of("fast","slow"));
            Journal.Lease oldLease=previous.claim("original-worker",30000);
            previous.append(oldLease,transaction(1));
            previous.release(oldLease);
            long parked=oldLease.epoch+1;
            try(Connection c=previous.connect()){
                c.setAutoCommit(false);
                JdbcJournal.execute(c,"INSERT INTO "+previous.table("writer_assignment_history")
                                +" (pipeline_id,assignment_id,node_id,previous_assignment,generation,activated_epoch,last_sequence)"
                                +" VALUES (?,?,?,?,?,?,?)",origin.pipelineId,recipient.writerAssignment,recipient.writerNode,
                        origin.writerAssignment,"generation",parked,1);
                JdbcJournal.execute(c,"UPDATE "+previous.table("writer_assignment")+" SET assignment_id=? WHERE pipeline_id=?",
                        recipient.writerAssignment,origin.pipelineId);
                JdbcJournal.execute(c,"UPDATE "+previous.table("job")+" SET epoch=?,format_version=15,run_state='HANDOFF_PARKED' WHERE pipeline_id=?",
                        parked,origin.pipelineId);
                c.commit();
            }
            assertThrows(JdbcJournal.Fenced.class,()->previous.claim("retired",30000));
            for(int format:List.of(15,11)){
                // The legacy transaction wrote RUNNING but left its exact first recipient epoch unclaimed.
                String state=format==15?"HANDOFF_PARKED":"RUNNING";
                try(Connection c=incoming.connect()){
                    JdbcJournal.execute(c,"UPDATE "+incoming.table("job")+" SET format_version=?,run_state=? WHERE pipeline_id=?",
                            format,state,recipient.pipelineId);
                }
                assertThrows(JdbcJournal.PipelinePaused.class,()->initialize(incoming));
                assertThrows(JdbcJournal.PipelinePaused.class,()->incoming.claim("direct-worker",30000));
                assertThrows(JdbcJournal.PipelinePaused.class,()->incoming.resumePipeline(0));
                assertThrows(JdbcJournal.PipelinePaused.class,()->incoming.resume("fast",0));
                assertEquals(state,incoming.status().get("run_state"));
                assertEquals(format,incoming.status().get("dataFormat"));
                assertEquals(parked,((Number)incoming.status().get("epoch")).longValue());
                assertEquals(transaction(1).position,incoming.captured());
            }
            try(Connection c=incoming.connect()){
                JdbcJournal.execute(c,"UPDATE "+incoming.table("job")+" SET epoch=? WHERE pipeline_id=?",parked+1,recipient.pipelineId);
            }
            // A legacy successor that already claimed an epoch before upgrade keeps its existing authority.
            Journal.Lease continued=incoming.claim("existing-legacy-writer",30000);
            assertEquals(parked+2,continued.epoch);
        }
    }
    @Test void frozenOriginalAssignmentUsesTheSameOrdinaryWriterFenceAndRetainsItsCut()throws Exception{
        JdbcJournal.Settings origin=settings();origin.writerAssignment=UUID.randomUUID().toString();
        origin.writerNode="original";origin.managedWriter=true;
        try(JdbcJournal journal=new JdbcJournal(origin)){
            journal.initializeStorage(Codec.sha256("config"),"generation",List.of("fast","slow"));
            var former=journal.claim("old-worker",30000);
            var expected=transaction(1);journal.append(former,expected);
            journal.release(former);
            long parked=former.epoch+1;
            try(Connection c=journal.connect()){
                c.setAutoCommit(false);
                var cut=new JournalWriterAssignment.CutProof(Codec.sha256("generation"),"c".repeat(64),List.of("fast","slow"),true,
                        new JournalWriterAssignment.ManagedCut("original",Codec.sha256(origin.writerAssignment),former.epoch,1,
                                Codec.sha256(Codec.encode(expected.position))));
                assertEquals("HANDOFF_MANAGED_CONTROL_CUT_INVALID",assertThrows(IllegalStateException.class,
                        ()->JournalWriterAssignment.freezeOriginal(c,origin.namespace,origin.pipelineId,origin.writerAssignment,cut)).getMessage());
                c.rollback();
                JdbcJournal.execute(c,"UPDATE "+journal.table("job")+" SET epoch=?,format_version=15,run_state='HANDOFF_PARKED' WHERE pipeline_id=?",
                        parked,origin.pipelineId);
                c.commit();
            }
            assertThrows(JdbcJournal.PipelinePaused.class,()->initialize(journal));
            assertThrows(JdbcJournal.PipelinePaused.class,()->journal.claim("from-old-configuration",30000));
            assertThrows(JdbcJournal.PipelinePaused.class,()->journal.heartbeat(former,30000));
            assertThrows(JdbcJournal.PipelinePaused.class,()->journal.resumePipeline(0));
            assertThrows(JdbcJournal.PipelinePaused.class,()->journal.resume("fast",0));
            assertThrows(JdbcJournal.PipelinePaused.class,()->journal.acknowledge(former,"fast",1));
            assertEquals("HANDOFF_PARKED",journal.status().get("run_state"));
            assertEquals(parked,((Number)journal.status().get("epoch")).longValue());
            assertEquals(expected.position,journal.captured());
        }
    }
    @Test void byteBudgetLimitsBatchButKeepsAnOversizedHeadTransaction()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);
            Journal.Lease lease=journal.claim("owner",30000);
            char[] characters=new char[3*1024*1024];
            Arrays.fill(characters,'x');
            String payload=new String(characters);
            for(int sequence=1;sequence<=3;sequence++){
                SourceTransaction transaction=transaction(sequence);
                transaction.changes.get(0).after.set(0,Cell.value(payload));
                journal.append(lease,transaction);
            }
            assertEquals(2,journal.read("fast",100).size());
            journal.acknowledge(lease,"fast",1);
            journal.acknowledge(lease,"fast",2);
            assertEquals(3,journal.read("fast",100).get(0).sequence);
            journal.acknowledge(lease,"fast",3);
            SourceTransaction large=transaction(4);
            large.changes.get(0).after.set(0,Cell.value(payload+payload+payload));
            journal.append(lease,large);
            journal.append(lease,transaction(5));
            List<Journal.Record> head=journal.read("fast",100);
            assertEquals(1,head.size());
            assertEquals(4,head.get(0).sequence);
            assertEquals(large.changes.get(0).after.get(0).value,head.get(0).transaction.changes.get(0).after.get(0).value);
            journal.acknowledge(lease,"fast",4);
            assertEquals(5,journal.read("fast",100).get(0).sequence);
        }
    }
    @Test void capacityFailureNeverAdvancesTheCapturedPosition()throws Exception{
        JdbcJournal.Settings settings=settings();settings.maxPendingBytes=Codec.encode(transaction(1)).getBytes(java.nio.charset.StandardCharsets.UTF_8).length+20;
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);journal.append(lease,transaction(1));
            assertThrows(JdbcJournal.Capacity.class,()->journal.append(lease,transaction(2)));assertEquals(transaction(1).position,journal.captured());
            journal.acknowledge(lease,"fast",1);journal.acknowledge(lease,"slow",1);journal.collect(lease,1);
            assertEquals(2,journal.append(lease,transaction(2)));
        }
    }
    @Test void captureCheckpointFailureRollsBackTheTransactionAndItsReceipt()throws Exception{
        JdbcJournal.Settings settings=settings();
        SourceTransaction first=transaction(1),failed=transaction(2);
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);
            Journal.Lease lease=journal.claim("owner",30000);
            assertEquals(1,journal.append(lease,first));
            Object originalBytes=journal.status().get("pendingBytes");
            // Reject the final job update, after the log and deduplication receipt are inserted.
            FailureReviewTest.sql(journal,"ALTER TABLE "+journal.table("job")
                    +" ADD CONSTRAINT reject_checkpoint CHECK (next_seq <= 2)");
            assertEquals("23513",assertThrows(SQLException.class,()->journal.append(lease,failed)).getSQLState());
            assertEquals(first.position,journal.captured());
            assertEquals(originalBytes,journal.status().get("pendingBytes"));
            assertEquals(List.of(1L),journal.read("fast",10).stream().map(record->record.sequence).toList());
            try(Connection connection=journal.connect();
                PreparedStatement query=connection.prepareStatement("SELECT COUNT(*) FROM "+journal.table("receipt")+" WHERE transaction_id=?")){
                query.setString(1,failed.id);
                try(ResultSet result=query.executeQuery()){
                    assertTrue(result.next());
                    assertEquals(0,result.getLong(1));
                }
            }
            FailureReviewTest.sql(journal,"ALTER TABLE "+journal.table("job")+" DROP CONSTRAINT reject_checkpoint");
            journal.release(lease);
        }
        try(JdbcJournal reopened=new JdbcJournal(settings)){
            initialize(reopened);
            Journal.Lease lease=reopened.claim("replacement",30000);
            assertEquals(first.position,reopened.captured());
            assertEquals(2,reopened.append(lease,failed));
            assertEquals(2,reopened.append(lease,failed));
            assertEquals(failed.position,reopened.captured());
            assertEquals(List.of(1L,2L),reopened.read("slow",10).stream().map(record->record.sequence).toList());
        }
    }
    @Test void retryDiagnosticsCannotResumeAPauseAdvanceCheckpointsOrBypassFencing()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);journal.retrying(lease,"fast","TARGET_CONNECTION_RETRY");Journal.Subscription sub=journal.subscriptions().get(0);assertEquals("RUNNING",sub.state);assertEquals(0,sub.acknowledged);assertEquals(0,sub.errorGeneration);assertEquals("TARGET_CONNECTION_RETRY",sub.errorCode);
            journal.retrying(lease,"fast",null);assertNull(journal.subscriptions().get(0).errorCode);journal.pause(lease,"fast","SQL_23514");journal.retrying(lease,"fast",null);sub=journal.subscriptions().get(0);assertEquals("PAUSED",sub.state);assertEquals("SQL_23514",sub.errorCode);assertEquals(1,sub.errorGeneration);
            journal.resume("fast",1);journal.release(lease);Journal.Lease next=journal.claim("new",30000);assertThrows(JdbcJournal.Fenced.class,()->journal.retrying(lease,"fast","TARGET_CONNECTION_RETRY"));journal.retrying(next,"fast",null);assertEquals(1,journal.subscriptions().get(0).errorGeneration);
        }
    }
    @Test void schemasAndSubscriptionsCannotSilentlyChangeIdentity()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);
            TableSchema schema=new TableSchema();schema.id="table";schema.database="db";schema.name="items";
            TableSchema.Column column=new TableSchema.Column();column.name="id";column.type=TableSchema.Type.UINT64;column.nullable=false;schema.columns.add(column);schema.primaryKey.add("id");
            journal.saveSchema(lease,schema);journal.saveSchema(lease,schema);assertEquals(1,journal.schemas().size());
            column.type=TableSchema.Type.STRING;assertThrows(IllegalStateException.class,()->journal.saveSchema(lease,schema));
            assertThrows(IllegalStateException.class,()->journal.initialize(Codec.sha256("other"),"generation",Arrays.asList("fast","slow")));
            assertThrows(IllegalStateException.class,()->journal.verifyIdentity(Codec.sha256("other"),Arrays.asList("fast","slow")));journal.verifyIdentity(Codec.sha256("config"),Arrays.asList("fast","slow"));
            assertThrows(IllegalStateException.class,()->journal.initialize(Codec.sha256("config"),"generation",Collections.singletonList("fast")));
        }
    }
    @Test void concurrentProducersUseTheLockedStreamCounterRatherThanDatabaseSequences()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);ExecutorService pool=Executors.newFixedThreadPool(4);
            try{
                List<Future<Long>> results=new ArrayList<>();
                for(int i=1;i<=16;i++){final int ordinal=i;results.add(pool.submit(()->{SourceTransaction tx=transaction(ordinal);tx.kind=SourceTransaction.Kind.SNAPSHOT;return journal.append(lease,tx);}));}
                Set<Long> sequences=new TreeSet<>();for(Future<Long> future:results)sequences.add(future.get(10,TimeUnit.SECONDS));
                assertEquals(16,sequences.size());assertEquals(1L,Collections.min(sequences));assertEquals(16L,Collections.max(sequences));assertNull(journal.captured(),"Snapshot records must never masquerade as captured binlog commits");
            }finally{pool.shutdownNow();}
        }
    }
    @Test void completedSnapshotArtifactsResumeWithDuplicateRowsAndIncompleteSessionsRestartSafely()throws Exception{
        JdbcJournal.Settings settings=settings();Journal.SnapshotState unfinished,complete;
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("first",30000);journal.baseline(lease,transaction(1).position);
            complete=journal.beginSnapshot(lease,"source",schema(),transaction(1).position);
            List<List<Cell>> duplicateRows=Arrays.asList(Collections.singletonList(Cell.value("same")),Collections.singletonList(Cell.value("same")));
            journal.appendSnapshot(lease,complete,0,duplicateRows);journal.appendSnapshot(lease,complete,0,duplicateRows);assertEquals(2,complete.rows);
            assertThrows(IllegalStateException.class,()->journal.snapshotParts("source","table",complete.snapshotId,0,1));
            assertThrows(IllegalStateException.class,()->journal.appendSnapshot(lease,complete,2,duplicateRows));journal.finishSnapshot(lease,complete);
            assertEquals(2,journal.snapshotParts("source","table",complete.snapshotId,0,1).get(0).rows.size());
            TableSchema second=schema();second.id="second";second.name="other";unfinished=journal.beginSnapshot(lease,"source",second,transaction(1).position);
            journal.appendSnapshot(lease,unfinished,0,Collections.singletonList(Collections.singletonList(Cell.value(null))));journal.release(lease);
        }
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("second",30000);
            assertEquals(complete.snapshotId,journal.beginSnapshot(lease,"source",schema(),transaction(2).position).snapshotId);
            TableSchema second=schema();second.id="second";second.name="other";Journal.SnapshotState restarted=journal.beginSnapshot(lease,"source",second,transaction(2).position);
            assertNotEquals(unfinished.snapshotId,restarted.snapshotId);assertEquals(0,restarted.rows);
            assertThrows(IllegalStateException.class,()->journal.appendSnapshot(lease,unfinished,1,Collections.singletonList(Collections.singletonList(Cell.value("stale")))));
            journal.finishSnapshot(lease,restarted);assertTrue(journal.snapshotParts("source","second",restarted.snapshotId,0,1).isEmpty());
            assertEquals(transaction(1).position,journal.captured(),"A later snapshot baseline is a dependency, not captured CDC progress");
            assertTrue(journal.dependencies().contains(transaction(2).position));
        }
    }
    @Test void snapshotCapacityAndManifestsAreCheckedBeforeCommit()throws Exception{
        JdbcJournal.Settings settings=settings();settings.maxPendingBytes=100;
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);Journal.SnapshotState state=journal.beginSnapshot(lease,"source",schema(),transaction(1).position);
            assertThrows(JdbcJournal.Capacity.class,()->journal.appendSnapshot(lease,state,0,Collections.singletonList(Collections.singletonList(Cell.value(String.join("",Collections.nCopies(200,"x")))))));
            assertEquals(0,journal.snapshot("source","table").rows);assertEquals(0,((Number)journal.status().get("snapshotBytes")).longValue());
            journal.appendSnapshot(lease,state,0,Collections.singletonList(Collections.singletonList(Cell.value("ok"))));
            Journal.SnapshotState stale=Codec.decode(Codec.encode(state),Journal.SnapshotState.class);stale.rows=0;
            assertThrows(IllegalStateException.class,()->journal.finishSnapshot(lease,stale));journal.finishSnapshot(lease,state);
        }
    }
    @Test void missingLogOrSnapshotPartsAreDetectedRatherThanAcknowledgedPast()throws Exception{
        JdbcJournal.Settings settings=settings();
        try(JdbcJournal journal=new JdbcJournal(settings)){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);
            journal.append(lease,transaction(1));journal.append(lease,transaction(2));journal.append(lease,transaction(3));journal.acknowledge(lease,"fast",1);
            Journal.SnapshotState state=journal.beginSnapshot(lease,"source",schema(),transaction(1).position);
            journal.appendSnapshot(lease,state,0,Collections.singletonList(Collections.singletonList(Cell.value("first"))));
            journal.appendSnapshot(lease,state,1,Collections.singletonList(Collections.singletonList(Cell.value("second"))));journal.finishSnapshot(lease,state);
            try(Connection c=JdbcConnections.open(settings.driver,settings.url,"","");Statement s=c.createStatement()){
                s.executeUpdate("DELETE FROM \"sync_log\".\"rm_log\" WHERE stream_seq=2");
                s.executeUpdate("DELETE FROM \"sync_log\".\"rm_snapshot_part\" WHERE part_no=0");
            }
            assertThrows(IllegalStateException.class,()->journal.read("fast",10));
            assertThrows(IllegalStateException.class,()->journal.acknowledge(lease,"fast",3));
            assertThrows(IllegalStateException.class,()->journal.snapshotParts("source","table",state.snapshotId,0,10));
        }
    }
    @Test void sharedPipelinePauseAndSourceErrorsCannotBeBypassedByAnotherOwner()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);Journal.Lease old=journal.claim("old",30000);journal.append(old,transaction(1));Journal.PipelineState paused=journal.pausePipeline();assertTrue(paused.epoch>old.epoch);assertEquals("PAUSED",paused.state);
            assertThrows(JdbcJournal.Fenced.class,()->journal.append(old,transaction(2)));assertThrows(JdbcJournal.PipelinePaused.class,()->journal.claim("standby",30000));
            assertThrows(IllegalStateException.class,()->journal.resumePipeline(paused.errorGeneration-1));assertEquals(paused.errorGeneration,journal.pausePipeline().errorGeneration);
            journal.resumePipeline(paused.errorGeneration);journal.resumePipeline(paused.errorGeneration);Journal.Lease next=journal.claim("standby",30000);journal.failPipeline(next,"DDL_PLAN_REQUIRED",PipelineFailure.Phase.DDL);
            assertEquals("ERROR",journal.status().get("run_state"));assertEquals("DDL_PLAN_REQUIRED",journal.status().get("errorCode"));assertEquals("DDL",journal.status().get("errorStage"));assertThrows(JdbcJournal.PipelinePaused.class,()->journal.claim("another",30000));assertEquals(transaction(1).position,journal.captured());
        }
    }
    @Test void gaussSlotGapKeepsAnUnpublishedFullSnapshotEligibleAfterRestart() throws Exception {
        var storage = settings();
        var initial = gaussCsn("31104966577");
        var first = gaussCsn("31104966578");
        var second = gaussCsn("31104966580");
        try (var journal = new JdbcJournal(storage)) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            journal.failPipeline(owner, GaussCnGapPlan.SLOT_AHEAD, PipelineFailure.Phase.SOURCE_CONNECT);
            assertNull(GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            var plan = gaussGap(journal, initial, first);
            assertThrows(SecurityException.class, () -> GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "denied-gauss-gap",
                    "a".repeat(64), "admin", "explicit approval", () -> { throw new SecurityException("FORBIDDEN"); }));
            assertNull(journal.captured());
            assertNull(GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "first-gauss-gap", "b".repeat(64), "admin", "explicit approval", () -> null);
        }
        try (var journal = new JdbcJournal(storage)) {
            assertEquals("RUNNING", journal.status().get("run_state"));
            assertNull(journal.captured(), "A full snapshot still needs to establish its baseline");
            assertEquals(first, GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            var owner = journal.claim("reopened", 30000);
            journal.failPipeline(owner, GaussCnGapPlan.SLOT_AHEAD, PipelineFailure.Phase.SOURCE_SNAPSHOT);
            var renewed = gaussGap(journal, first, second);
            GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), renewed, "second-gauss-gap", "c".repeat(64), "admin", "second approval", () -> null);
            assertNull(journal.captured());
            assertEquals(second, GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            assertEquals(0L, journal.status().get("lastSequence"));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"source_exclusion", "source_gap"})
    void exclusionLedgerDistinguishesEmptyMissingAndOtherFailures(String name) throws Exception {
        try (var journal = new JdbcJournal(settings())) {
            initialize(journal);
            journal.failPipeline(journal.claim("initial", 30000), GaussCnGapPlan.SLOT_AHEAD, PipelineFailure.Phase.SOURCE_CONNECT);
            var plan = gaussGap(journal, gaussCsn("30"), gaussCsn("31"));
            GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "test-startup",
                    "b".repeat(64), "admin", "startup", () -> null);
            try (var db = journal.connect(); var change = db.createStatement()) {
                JdbcSourceExclusion.verify(journal, db);
                String table = journal.table(name);
                change.executeUpdate("DELETE FROM " + table);
                var empty = assertThrows(IllegalStateException.class, () -> JdbcSourceExclusion.verify(journal, db));
                assertEquals("CAPTURE_EXCLUSION_LEDGER_LOST", empty.getMessage());
                assertNull(empty.getCause());
                change.execute("DROP TABLE " + table);
                var missing = assertThrows(IllegalStateException.class, () -> JdbcSourceExclusion.verify(journal, db));
                assertEquals("CAPTURE_EXCLUSION_LEDGER_LOST", missing.getMessage());
                assertInstanceOf(SQLException.class, missing.getCause());
                change.execute("CREATE TABLE " + table + " (wrong_column INT)");
                assertThrows(SQLException.class, () -> JdbcSourceExclusion.verify(journal, db));
            }
        }
    }

    @Test void ddlBaselineRequiresAllReceiptsToBeVerifiedStartupDecisions() throws Exception {
        try (var journal = new JdbcJournal(settings())) {
            initialize(journal);
            var owner=journal.claim("initial",30000);
            journal.failPipeline(owner,GaussCnGapPlan.SLOT_AHEAD,PipelineFailure.Phase.SOURCE_CONNECT);
            var plan=gaussGap(journal,gaussCsn("30"),gaussCsn("31"));
            GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal),plan,"test-startup",
                    "b".repeat(64),"admin","startup",()->null);
            try (var db=journal.connect()) {
                assertTrue(JdbcSourceExclusion.onlyBaseline(journal,db,"fast",
                        (key,r)->JdbcGaussDdlReplay.baselineDecision(key,r,gaussCsn("35"))));
                assertFalse(JdbcSourceExclusion.onlyBaseline(journal,db,"fast",
                        (key,r)->JdbcGaussDdlReplay.baselineDecision(key,r,gaussCsn("29"))));
                db.setAutoCommit(false);
                try (var change=db.createStatement()) {
                    change.executeUpdate("UPDATE "+journal.table("source_gap")+" SET after_seq=5");
                    assertFalse(JdbcSourceExclusion.onlyBaseline(journal,db,"fast",(key,r)->true));
                    db.rollback();
                    change.executeUpdate("UPDATE "+journal.table("source_gap")+" SET receipt_hash='unknown'");
                    assertFalse(JdbcSourceExclusion.onlyBaseline(journal,db,"fast",(key,r)->true));
                    db.rollback();
                }
            }
        }
    }

    @Test void gaussDdlDistinguishesAnExcludedIntervalFromPendingDelivery() throws Exception {
        try (var journal = new JdbcJournal(settings())) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            var start = gaussCsn("31106988763");
            var tx = transaction(1);
            tx.changes.clear();
            tx.position = start;
            journal.append(owner, tx);
            journal.normalize(owner,journal.read("slow",1).getFirst(),Map.of(),Map.of(),(position,id)->false);
            for (String id : List.of("fast","slow")) journal.acknowledge(owner,id,1);
            journal.failPipeline(owner, GaussCnGapPlan.SLOT_AHEAD, PipelineFailure.Phase.SOURCE_CONNECT);
            var plan = gaussGap(journal,start,gaussCsn("31106990000"));
            GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal),plan,"ddl-cut","a".repeat(64),
                    "admin","verified cut",()->null);
            try (var db = journal.connect()) {
                db.setAutoCommit(false);
                var targets = List.of("fast","slow").stream().map(id -> {
                    var target = new PipelineConfig.Target();
                    target.id = id;
                    return target;
                }).toList();
                var state = journal.locked(db);
                assertEquals("GAUSSDB_DDL_SOURCE_EXCLUSION",assertThrows(IllegalStateException.class,
                        ()->JdbcSchemaRecovery.requireDrained(db,journal,targets,1,state,"GAUSSDB_DDL")).getMessage());
                // Even an eligible automatic ADD cannot cover a gap after snapshot delivery.
                assertEquals("GAUSSDB_DDL_SOURCE_EXCLUSION",assertThrows(IllegalStateException.class,
                        ()->JdbcSchemaRecovery.requireDrained(db,journal,targets,1,state,"GAUSSDB_DDL",
                                (key,receipt)->true)).getMessage());
                db.rollback();
            }
        }
    }

    @Test void gaussSlotGapResumesAnExistingCheckpointWithNoSyntheticAcknowledgment() throws Exception {
        var storage = settings();
        var required = gaussCsn("31104966577");
        var resume = gaussCsn("31104966578");
        try (var journal = new JdbcJournal(storage)) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            var tx = transaction(1);
            tx.position = required;
            journal.append(owner, tx);
            journal.acknowledge(owner, "fast", 1);
            journal.failPipeline(owner, GaussCnGapPlan.SLOT_AHEAD, PipelineFailure.Phase.SOURCE_CONNECT);
            var plan = gaussGap(journal, required, resume);
            var receipt = GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "confirmed-cut", "d".repeat(64), "admin", "explicit approval", () -> null);
            assertEquals(GaussCnGapPlan.CODE, receipt.get("code"));
            assertEquals("31104966577", receipt.get("requiredCsn"));
            assertEquals("31104966578", receipt.get("resumeCsn"));
            assertEquals("confirmed-cut", GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "confirmed-cut",
                    "d".repeat(64), "admin", "explicit approval", () -> null).get("operationId"));
            assertEquals("SOURCE_REVIEW_STALE", assertThrows(IllegalStateException.class, () -> GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal),
                    plan, "stale-gauss-cut", "e".repeat(64), "admin", "explicit approval", () -> null)).getMessage());
        }
        try (var journal = new JdbcJournal(storage)) {
            assertEquals(resume, journal.captured());
            assertEquals(1L, journal.status().get("lastSequence"));
            assertEquals(List.of(1L, 0L), journal.subscriptions().stream().map(subscription -> subscription.acknowledged).toList());
            assertEquals(true, journal.status().get("hasSourceExclusions"));
            assertEquals(1, ((List<?>)journal.captureExclusions("", 20).get("exclusions")).size());
        }
    }

    @Test void gaussVerifiedNewCsnAfterReplicationFailureRecordsAGapWithoutMovingTargetReceipts() throws Exception {
        try (var journal = new JdbcJournal(settings())) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            var start = gaussCsn("31106988763");
            var tx = transaction(1);
            tx.position = start;
            journal.append(owner, tx);
            journal.acknowledge(owner, "fast", 1);
            journal.failPipeline(owner, GaussCnGapPlan.REPLICATION_HBA_MISSING, PipelineFailure.Phase.SOURCE_CONNECT);
            var next = gaussCsn("31106990000");
            var plan = gaussGap(journal, start, next);
            var receipt = GaussRecoveryJournal.commitGaussGap(JdbcSourceExclusion.ledger(journal), plan, "approved-connection-cut", "a".repeat(64),
                    "admin", "explicit choice of verified cut", () -> null);
            assertEquals(GaussCnGapPlan.CODE, receipt.get("code"));
            assertEquals(next, journal.captured());
            assertEquals("RUNNING", journal.status().get("run_state"));
            assertEquals(List.of(1L, 0L), journal.subscriptions().stream().map(subscription -> subscription.acknowledged).toList());
        }
    }

    @Test void gaussKeylessRiskApprovalSurvivesRestartWithoutAdvancingCaptureOrAcknowledgments() throws Exception {
        var storage = settings();
        var affected = Map.of("app.databasechangelog", "a".repeat(64), "app.ledger", "b".repeat(64));
        try (var journal = new JdbcJournal(storage)) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            journal.failPipeline(owner, GaussKeylessRiskPlan.LEGACY_IDENTITY_REQUIRED, PipelineFailure.Phase.SOURCE_DISCOVERY);
            var state = journal.status();
            var plan = new GaussKeylessRiskPlan("pipeline", "generation", (long) state.get("epoch"),
                    (long) state.get("errorGeneration"), affected, List.of("fast", "slow"));
            assertThrows(SecurityException.class, () -> GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), plan, "denied-keyless",
                    "c".repeat(64), "admin", "accepted risk", () -> { throw new SecurityException("FORBIDDEN"); }));
            assertTrue(GaussRecoveryJournal.keylessTables(JdbcSourceExclusion.ledger(journal)).isEmpty());
            assertEquals("ERROR", journal.status().get("run_state"));

            var receipt = GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), plan, "allow-keyless", "d".repeat(64), "admin", "accepted risk", () -> null);
            assertEquals(GaussKeylessRiskPlan.CODE, receipt.get("code"));
            assertEquals("allow-keyless", GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), plan, "allow-keyless", "d".repeat(64),
                    "admin", "accepted risk", () -> null).get("operationId"));
            assertEquals("GAUSSDB_CDC_KEYLESS_REVIEW_STALE", assertThrows(IllegalStateException.class,
                    () -> GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), plan, "stale-keyless", "e".repeat(64),
                            "admin", "accepted risk", () -> null)).getMessage());
        }
        try (var journal = new JdbcJournal(storage)) {
            assertEquals(affected, GaussRecoveryJournal.keylessTables(JdbcSourceExclusion.ledger(journal)));
            var state = journal.status();
            assertEquals("RUNNING", state.get("run_state"));
            assertEquals(List.of("app.databasechangelog", "app.ledger"), state.get("gaussKeylessIdentityRiskTables"));
            assertEquals(true, state.get("hasOpenGaps"));
            assertNull(journal.captured());
            assertNull(GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            assertEquals(0L, state.get("lastSequence"));
            assertEquals(List.of(0L, 0L), journal.subscriptions().stream().map(subscription -> subscription.acknowledged).toList());
        }
    }

    @Test void gaussKeylessReviewForOldSlotMismatchRequiresVerifiedStartupCsn() throws Exception {
        var storage = settings();
        var affected = Map.of("app.databasechangelog", "a".repeat(64));
        var subscriptions = List.of("fast", "slow");
        try (var journal = new JdbcJournal(storage)) {
            initialize(journal);
            var owner = journal.claim("original", 30000);
            journal.failPipeline(owner, "GAUSSDB_CDC_START_SLOT_MISMATCH", PipelineFailure.Phase.SOURCE_CONNECT);
            var state = journal.status();
            long epoch = (long) state.get("epoch");
            long errorGeneration = (long) state.get("errorGeneration");
            var ordinary = new GaussKeylessRiskPlan("pipeline", "generation", epoch, errorGeneration, affected, subscriptions);
            assertFalse(Codec.encode(ordinary).contains("verifiedStartCsn"));
            assertEquals("GAUSSDB_CDC_KEYLESS_REVIEW_STALE", assertThrows(IllegalStateException.class,
                    () -> GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), ordinary, "ordinary-keyless", "e".repeat(64),
                            "admin", "accepted risk", () -> null)).getMessage());
            var verified = new GaussKeylessRiskPlan("pipeline", "generation", epoch, errorGeneration,
                    affected, subscriptions, "31104544677");
            assertNotEquals(ordinary.hash(), verified.hash());
            var receipt = GaussRecoveryJournal.commitGaussKeyless(JdbcSourceExclusion.ledger(journal), verified, "approved-start-keyless",
                    "f".repeat(64), "admin", "accepted risk", () -> null);
            assertEquals(GaussKeylessRiskPlan.CODE, receipt.get("code"));
            assertEquals(affected, GaussRecoveryJournal.keylessTables(JdbcSourceExclusion.ledger(journal)));
            assertNull(journal.captured());
            assertNull(GaussRecoveryJournal.initialPosition(JdbcSourceExclusion.ledger(journal)));
            assertEquals(0L, journal.status().get("lastSequence"));
        }
    }

    private static SourcePosition gaussCsn(String csn) {
        return new SourcePosition(1, "GAUSSDB", "test-cluster", Map.of("slot", "rm_task", "csn", csn));
    }

    private static GaussCnGapPlan gaussGap(JdbcJournal journal, SourcePosition required, SourcePosition resume)
            throws Exception {
        var state = journal.status();
        return new GaussCnGapPlan("pipeline", "generation", (long)state.get("epoch"),
                (long)state.get("errorGeneration"), (long)state.get("lastSequence"), journal.captured(),
                required, resume, "f".repeat(64), List.of("fast", "slow"));
    }

    @Test void snapshotPreviewSeparatesSourceArtifactsFromEveryTargetsDurableAcknowledgments()throws Exception{
        try(JdbcJournal journal=new JdbcJournal(settings())){
            initialize(journal);Journal.Lease lease=journal.claim("owner",30000);TableSchema table=schema();journal.saveSchema(lease,table);Journal.SnapshotState snapshot=journal.beginSnapshot(lease,"source",table,transaction(1).position);journal.appendSnapshot(lease,snapshot,0,Collections.singletonList(Collections.singletonList(Cell.value("prepared"))));journal.finishSnapshot(lease,snapshot);
            Map<String,Object> preview = journal.snapshotSummary(1);
            assertEquals(1L, preview.get("completed_tables"));
            assertEquals("1", preview.get("snapshot_rows"));
            assertEquals(Map.of(), preview.get("snapshotAcknowledgments"));
            assertEquals(Map.of(), preview.get("snapshotAcknowledgedRows"));
            journal.acknowledgeSnapshot(lease, "fast", snapshot);
            assertEquals(Map.of("fast", 1L), journal.snapshotSummary(1).get("snapshotAcknowledgedRows"));
            assertEquals(0, journal.collectSnapshots(lease, 100));
            journal.acknowledgeSnapshot(lease, "slow", snapshot);
            assertEquals(1, journal.collectSnapshots(lease, 100));
            var retained = journal.snapshotSummary(1);
            assertEquals(Map.of("fast", 1L, "slow", 1L), retained.get("snapshotAcknowledgments"));
            assertEquals(Map.of("fast", 1L, "slow", 1L), retained.get("snapshotAcknowledgedRows"));
        }
    }
    @Test void snapshotOnlyCompletesAfterDurableManifestAndDoesNotPinStreamHistory()throws Exception{
        JdbcJournal.Settings settings=settings();
        settings.snapshotOnlyTargets=Set.of("slow");
        try(var journal=new JdbcJournal(settings)){
            initialize(journal);
            var lease=journal.claim("original",30000);
            var table=schema();
            var snapshot=journal.beginSnapshot(lease,"source",table,transaction(1).position);
            journal.finishSnapshot(lease,snapshot);
            assertThrows(IllegalStateException.class,()->journal.completeSnapshotDelivery(lease,"slow",1));
            journal.append(lease,transaction(1));
            journal.acknowledge(lease,"fast",1);
            assertEquals(1,journal.collect(lease,100),"Snapshot-only target must never pin CDC retention");
            journal.acknowledgeSnapshot(lease,"slow",snapshot);
            journal.completeSnapshotDelivery(lease,"slow",1);
            journal.release(lease);
        }
        try(var journal=new JdbcJournal(settings)){
            initialize(journal);
            var lease=journal.claim("replacement",30000);
            var completed=journal.subscriptions().getLast();
            assertEquals(Journal.SNAPSHOT_DONE,completed.state);
            assertEquals(0,completed.acknowledged);
            assertTrue(journal.read("slow",10).isEmpty());
            assertThrows(IllegalStateException.class,()->journal.resume("slow",0));
            journal.pause(lease,"slow","TARGET_SQL_ERROR");
            assertEquals(Journal.SNAPSHOT_DONE,journal.subscriptions().getLast().state);
            journal.append(lease,transaction(2));
            assertEquals(2,journal.read("fast",10).getFirst().sequence);
        }
    }
    @Test void initialIncrementalBoundaryPersistsAndAdvancesWithoutAFakePublication()throws Exception{
        JdbcJournal.Settings settings=settings();
        settings.incrementalOnlyTargets=Set.of("slow");
        var before=transaction(1);
        before.changes.clear();
        try(var journal=new JdbcJournal(settings)){
            initialize(journal);
            var lease=journal.claim("original",30000);
            assertTrue(journal.subscriptionStarts(lease,null).isEmpty());
            assertEquals(before.position,journal.subscriptionStarts(lease,before.position).get("slow"));
            journal.append(lease,before);
            var store=new JdbcPublicationStore(journal,"slow",lease);
            store.activate(lease.epoch);
            assertThrows(IllegalStateException.class,()->journal.acknowledgeBeforeSubscriptionStart(lease,"slow",1));
            journal.normalize(lease,journal.read("slow",1).getFirst(),Map.of(),Map.of(),(position,id)->false);
            journal.acknowledgeBeforeSubscriptionStart(lease,"slow",1);
            var checkpoint=store.checkpoint();
            assertEquals(1,checkpoint.sequence);
            assertNull(checkpoint.transactionId);
            assertNull(checkpoint.transactionHash);
            assertEquals("1",journal.subscriptionStartProgress().get("slow").get("excludedBeforeStartThrough"));
            journal.release(lease);
        }
        try(var journal=new JdbcJournal(settings)){
            initialize(journal);
            var lease=journal.claim("replacement",30000);
            var later=transaction(2);
            assertEquals(before.position,journal.subscriptionStarts(lease,later.position).get("slow"));
            journal.append(lease,later);
            assertEquals(2,journal.read("slow",1).getFirst().sequence);
        }
        settings.pipelineId="missing-start";
        try(var journal=new JdbcJournal(settings)){
            initialize(journal);
            var lease=journal.claim("replacement",30000);
            new JdbcPublicationStore(journal,"slow",lease).activate(lease.epoch);
            var failure=assertThrows(IllegalStateException.class,
                    ()->journal.subscriptionStarts(lease,before.position));
            assertEquals("TARGET_START_POSITION_MISSING",failure.getMessage());
        }
    }
}
