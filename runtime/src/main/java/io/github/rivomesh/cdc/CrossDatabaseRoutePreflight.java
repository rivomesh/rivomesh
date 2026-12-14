package io.github.rivomesh.cdc;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JournalStoreProvider.Maintenance;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Checks a separately prepared destination copy against a stopped original route. */
public final class CrossDatabaseRoutePreflight {
    private static final int MAX_ROWS = 10_000, MAX_ROW_BYTES = 256 * 1024, MAX_PROJECTION_BYTES = 2 * 1024 * 1024;
    private static final long MAX_SCAN_BYTES = 16L * 1024 * 1024;
    private static final long REVIEW_MILLIS = 20_000;

    private CrossDatabaseRoutePreflight() {}

    public record Relation(String databaseSha256, String schema, String table, String oid, String fileNode,
                           String catalogSha256) {}
    public record Cut(String generation, long journalEpoch, long targetEpoch, long sequence,
                      String sourcePositionSha256, String snapshotId, String sourceReceiptSha256,
                      String targetReceiptSha256, boolean retainedProjectionVerified) {}
    public record Review(String state, String pipelineId, String subscriptionId, String sourceTable,
                         Relation original, Relation candidate, Cut cut, long verifiedRows, String rowsSha256,
                         String planSha256) {}
    public record ManagementReview(Review review, boolean managedWriteProfile) {}

    record Route(PipelineConfig.Target original, PipelineConfig.Target candidate,
                         TableRouting.Rule from, TableRouting.Rule to) {}
    record Database(String system, String oid) {
        String fingerprint() { return hash(List.of(system, oid)); }
        JdbcCrossDatabaseRoutes.Database nativeIdentity() { return new JdbcCrossDatabaseRoutes.Database(system, oid); }
    }
    private record Rows(long count, String sha256) {}
    record CapturedCut(Cut cut, TableSchema schema) {}
    private record SourceReceipt(String hash, boolean projectionVerified) {}

    public static Review review(PipelineConfig original, PipelineConfig candidate) throws Exception {
        return review(original, candidate, () -> {});
    }

    /** Retains the default review limit and also honours the caller's monotonic deadline. */
    public static Review review(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos) throws Exception {
        return reviewForManagement(original, candidate, ownerDeadlineNanos).review();
    }

    public static ManagementReview reviewForManagement(PipelineConfig original, PipelineConfig candidate, long deadline) throws Exception {
        return review(original, candidate, deadline, () -> {});
    }

    static Review review(PipelineConfig original, PipelineConfig candidate, Runnable betweenSnapshots) throws Exception {
        return review(original, candidate, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REVIEW_MILLIS), betweenSnapshots).review();
    }

    private static ManagementReview review(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos,
                                 Runnable betweenSnapshots) throws Exception {
        original.validate();
        candidate.validate();
        var route = route(original, candidate);
        long now = System.nanoTime();
        long deadline = now + Math.min(TimeUnit.MILLISECONDS.toNanos(REVIEW_MILLIS), ownerDeadlineNanos - now);
        var observed = observe(original, candidate, route, deadline);
        betweenSnapshots.run();
        try {
            if (!observed.equals(observe(original, candidate, route, deadline))) throw fail("CROSS_DATABASE_ROUTE_REVIEW_STALE");
        } catch (IllegalStateException changed) {
            if ("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT".equals(changed.getMessage())) throw changed;
            throw fail("CROSS_DATABASE_ROUTE_REVIEW_STALE");
        }
        remaining(deadline);
        return observed;
    }

    static Route route(PipelineConfig before, PipelineConfig after) {
        if (!before.supportsLegacyTask(LegacyTaskFeature.COORDINATED_ROUTE_CHANGE) || before.targets.size()!=1 || after.targets.size()!=1
                || !"EXTERNAL".equals(before.journal.mode)
                || before.journal.writerAssignment!=null || before.journal.managedWriter || before.journal.splitStoreHandoff
                || before.journal.replicateLocalJournal || before.journal.automaticFailover) {
            throw fail("CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED");
        }
        var original = before.targets.getFirst();
        var candidate = after.targets.getFirst();
        requireOrdinaryTarget(before.journal, original);
        requireOrdinaryTarget(before.journal, candidate);
        if (!Objects.equals(before.journal.url, original.url) || !Objects.equals(before.journal.username, original.username))
            throw fail("CROSS_DATABASE_ROUTE_ORIGINAL_JOURNAL_NOT_COLOCATED");
        var from = original.tableRoutes.getFirst();
        var to = candidate.tableRoutes.getFirst();
        if (!Objects.equals(from.sourceDatabase(), to.sourceDatabase()) || !Objects.equals(from.sourceTable(), to.sourceTable())
                || !unchangedSettings(before).equals(unchangedSettings(after))) throw fail("CROSS_DATABASE_ROUTE_CONFIG_SCOPE_CHANGED");
        return new Route(original, candidate, from, to);
    }

    private static void requireOrdinaryTarget(PipelineConfig.Storage journal, PipelineConfig.Target target) {
        if (!JournalStores.supportsTargetMaintenance(journal, target.productId(), Maintenance.CROSS_DATABASE)
                || !JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.CROSS_DATABASE_ROUTES) || target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                || target.existingForeignKeys || !target.explicitTablesOnly || target.tableRoutes.size()!=1
                || target.tableRoutes.getFirst().sharded()) throw fail("CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED");
    }

    private static ObjectNode unchangedSettings(PipelineConfig config) {
        ObjectNode document = Codec.JSON.valueToTree(config);
        ((ObjectNode)document.path("targets").get(0)).remove(List.of("url","username","password","metadataSchema","tableRoutes"));
        return document;
    }

    private static ManagementReview observe(PipelineConfig before, PipelineConfig after, Route route, long deadline) throws Exception {
        try (var original = connect(route.original,deadline); var target = connect(route.candidate,deadline);
             var sourceGuard = new RepairConnectionGuard(original,remaining(deadline));
             var targetGuard = new RepairConnectionGuard(target,remaining(deadline))) {
            var originalRoutes = nativeRoutes(route.original);
            var candidateRoutes = nativeRoutes(route.candidate);
            pin(original, originalRoutes, route.from, true);
            pin(target, candidateRoutes, route.to, true);
            var sourceId = physicalDatabase(original, originalRoutes, true);
            var targetId = physicalDatabase(target, candidateRoutes, true);
            if (sourceId.equals(targetId)) throw fail("CROSS_DATABASE_ROUTE_SAME_DATABASE");
            try (var journal = JdbcJournal.openReview(before.existingJournalSettings(),original)) {
                var captured = cut(before,route,journal,original);
                TableSchema table = captured.schema;
                try (var shape = JdbcSink.openSchemaReview(after.targetSettings(route.candidate,captured.cut.generation),target)) {
                    shape.validateShape(target,table);
                }
                var originalRelation = relation(original, originalRoutes, sourceId, route.from);
                var targetRelation = relation(target, candidateRoutes, targetId, route.to);
                if (!originalRelation.catalogSha256.equals(targetRelation.catalogSha256))
                    throw fail("CROSS_DATABASE_ROUTE_TARGET_CATALOG_MISMATCH");
                requireUnclaimed(target,route);
                var originalRows = rows(original, route.original, route.from, table, sourceGuard);
                var targetRows = rows(target, route.candidate, route.to, table, targetGuard);
                if (!originalRows.equals(targetRows)) throw fail("CROSS_DATABASE_ROUTE_ROWS_MISMATCH");
                sourceGuard.verify();
                targetGuard.verify();
                String plan = hash(List.of(before.fingerprint(),after.fingerprint(),originalRelation,targetRelation,captured.cut,originalRows));
                var review = new Review("COPY_VERIFIED",before.pipelineId,route.original.id,table.qualifiedName(),originalRelation,
                        targetRelation,captured.cut,originalRows.count,originalRows.sha256,plan);
                return new ManagementReview(review,
                        originalRoutes.managedWriterSettings(original) && candidateRoutes.managedWriterSettings(target));
            }
        } catch (SQLException error) {
            remaining(deadline);
            String state = error.getSQLState();
            if ("42P01".equals(state)||"3F000".equals(state)) throw fail("CROSS_DATABASE_ROUTE_RELATION_MISSING");
            if ("55P03".equals(state)||"57014".equals(state)) throw fail("CROSS_DATABASE_ROUTE_READ_BUSY");
            if ("42501".equals(state)) throw fail("CROSS_DATABASE_ROUTE_READ_DENIED");
            throw fail("CROSS_DATABASE_ROUTE_READ_UNAVAILABLE");
        } catch (IllegalStateException error) {
            if ("REPAIR_TIMED_OUT".equals(error.getMessage())) throw fail("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
            throw error;
        }
    }

    static Connection connect(PipelineConfig.Target target, long deadline) throws SQLException {
        long loginMillis = Math.min(3_000, remaining(deadline));
        var routes = nativeRoutes(target);
        if (io.github.rivomesh.JdbcConnections.hasManagedCaReference(target.url))
            return io.github.rivomesh.platform.WorkerJdbcTrust.openBounded(PipelineConfig.targetDriver(target),
                    target.url, target.username, target.password, java.util.Map.of("loginTimeout", String.valueOf(loginMillis / 1000.0),
                            "connectTimeout", "3", "socketTimeout", "5", "cancelSignalTimeout", "1"));
        return routes.connect(target.url, target.username, target.password, loginMillis);
    }

    static void pin(Connection connection, JdbcCrossDatabaseRoutes nativeRoutes, TableRouting.Rule rule, boolean readOnly)
            throws SQLException {
        nativeRoutes.pin(connection, targetRelation(rule), readOnly);
    }

    static Database physicalDatabase(Connection connection, JdbcCrossDatabaseRoutes nativeRoutes, boolean pinnedReadOnly)
            throws SQLException {
        var database = nativeRoutes.physicalDatabase(connection, pinnedReadOnly);
        return new Database(database.systemId(), database.objectId());
    }

    static CapturedCut cut(PipelineConfig config,Route route,JdbcJournal journal,Connection c)throws Exception {
        journal.verifyIdentity(c,config.fingerprint(),config.subscribers());
        var job=journal.readJob(c);
        if(job.get("owner")!=null&&(long)job.get("lease")>journal.now(c)) throw fail("CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED");
        boolean healthy="RUNNING".equals(job.get("state"))&&job.get("errorCode")==null;
        boolean stopped="PAUSED".equals(job.get("state"))&&"OPERATOR_PAUSED".equals(job.get("errorCode"));
        if(!healthy&&!stopped) throw fail("CROSS_DATABASE_ROUTE_HEALTHY_CUT_REQUIRED");
        long sequence=(long)job.get("next")-1,epoch=(long)job.get("epoch");
        var sub=journal.subscription(c,route.original.id,false);
        if(sequence<0||epoch<1||!"RUNNING".equals(sub.state)||sub.errorCode!=null
                ||(long)job.get("normalized")!=sequence||sub.acknowledged!=sequence)
            throw fail("CROSS_DATABASE_ROUTE_DRAIN_REQUIRED");
        if(JdbcJournal.hasTargetGaps((int)job.get("format"))){
            JdbcSkipJournal.requireNoPending(journal,c,route.original.id);
            if(Boolean.TRUE.equals(JdbcSkipJournal.summary(journal,c).get("hasGaps")))
                throw fail("CROSS_DATABASE_ROUTE_GAPS_REQUIRE_PLAN");
        }
        var schemas=journal.currentSchemas(c);
        if(schemas.size()!=1) throw fail("CROSS_DATABASE_ROUTE_TABLE_SCOPE_UNSUPPORTED");
        var table=schemas.getFirst();
        if(!route.from.sourceDatabase().equals(table.database)||!route.from.sourceTable().equals(table.name)
                ||table.primaryKey.isEmpty()||table.columns.size()>128||table.primaryKey.size()>8
                ||table.primaryKey.stream().anyMatch(key->!Set.of(TableSchema.Type.INT64,TableSchema.Type.UINT64,
                    TableSchema.Type.DECIMAL,TableSchema.Type.STRING).contains(table.columns.get(table.column(key)).type)))
            throw fail("CROSS_DATABASE_ROUTE_TABLE_SCOPE_UNSUPPORTED");
        var snapshot=journal.snapshot(c,"source",table.id,false);
        if(snapshot==null||!"COMPLETE".equals(snapshot.state)||snapshot.snapshotId==null)
            throw fail("CROSS_DATABASE_ROUTE_SNAPSHOT_UNVERIFIED");
        try(var query=c.prepareStatement("SELECT snapshot_id FROM "+journal.table("snapshot_ack")
                +" WHERE pipeline_id=? AND subscription_id=? AND snapshot_scope='source' AND table_id=?")){
            query.setString(1,config.pipelineId);query.setString(2,route.original.id);query.setString(3,table.id);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!snapshot.snapshotId.equals(rows.getString(1))) throw fail("CROSS_DATABASE_ROUTE_SNAPSHOT_UNVERIFIED");
            }
        }
        String sourcePosition=(String)job.get("captured"),generation=(String)job.get("generation");
        if(sourcePosition==null||generation==null) throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        var captured=Codec.decode(sourcePosition,SourcePosition.class);
        if(!config.source.clusterId.equals(captured.getSourceId())
                ||!DatabaseSources.coversRetainedPosition(config.effectiveSourceType(),captured,snapshot.baseline))
            throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        JdbcSink.requireConsistentTargetCut(config.targetSettings(route.original,generation),c,
                List.of(table),Map.of(table.id,snapshot),sequence,epoch,false);
        var receipts = JdbcTargets.receiptRelation(route.original, "job");
        var targetReceipt = nativeRoutes(route.original).cutoverStore().readReceipt(c, receipts,
                config.pipelineId, route.original.id, generation, sequence);
        if (targetReceipt == null) throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        String targetHash = targetReceipt.transactionHash();
        var sourceReceipt = sourceReceipt(journal, c, sequence, targetReceipt.transactionId(), targetHash, table);
        return new CapturedCut(new Cut(generation, epoch, targetReceipt.epoch(), sequence, Codec.sha256(sourcePosition),
                snapshot.snapshotId, sourceReceipt.hash, targetHash, sourceReceipt.projectionVerified), table);
    }

    private static SourceReceipt sourceReceipt(JdbcJournal journal,Connection c,long sequence,String transaction,
                                               String targetHash,TableSchema table)throws SQLException {
        if(sequence==0)return new SourceReceipt(null,false);
        var receipt = journal.readCutReceipt(c, sequence, transaction, MAX_PROJECTION_BYTES);
        if (receipt == null || !io.github.rivomesh.recovery.FailureEvidence.hash(receipt.sourceHash()))
            throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        // Once an acknowledged payload is reclaimed, the immutable source and native sink receipts remain.
        if (receipt.normalizedSourceHash() == null) return new SourceReceipt(receipt.sourceHash(), false);
        String payload = receipt.normalizedPayload();
        if (payload == null) throw fail("CROSS_DATABASE_ROUTE_RECEIPT_LIMIT");
        if (!receipt.sourceHash().equals(receipt.normalizedSourceHash()) || !Codec.sha256(payload).equals(receipt.normalizedHash()))
            throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        var normalized = Codec.decode(payload, SourceTransaction.class);
        if (!transaction.equals(normalized.id)) throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        var projected = TransactionProjection.project(normalized, change -> table.id.equals(change.tableId) ? table : null,
                ignored -> true);
        if (!Codec.sha256(Codec.encode(projected)).equals(targetHash)) throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        return new SourceReceipt(receipt.sourceHash(), true);
    }

    static Relation relation(Connection c, JdbcCrossDatabaseRoutes nativeRoutes, Database database, TableRouting.Rule rule)
            throws SQLException {
        var nativeRelation = nativeRoutes.observeRelation(c, targetRelation(rule));
        return new Relation(database.fingerprint(), rule.targetNamespace(), rule.targetTable(),
                nativeRelation.objectId(), nativeRelation.fileNode(), nativeRelation.catalogSha256());
    }

    static void requireUnclaimed(Connection c, Route route) throws SQLException {
        JdbcTargets.dialect(route.candidate).checkOwnershipLayout(c, route.to.targetNamespace());
        JdbcTargets.require(route.candidate.productId()).provider().checkReceiptLayout(c, route.candidate.metadataSchema);
        nativeRoutes(route.candidate).requireUnclaimed(c,
                new JdbcTargetMaintenance.Relation(route.to.targetNamespace(), JdbcTargets.dialect(route.candidate).ownershipTable()),
                JdbcTargets.receiptRelation(route.candidate, "job"));
    }

    static void verifyRows(Connection connection, PipelineConfig.Target target, TableRouting.Rule rule,
                           TableSchema table, Review expected, RepairConnectionGuard guard) throws Exception {
        var observed = rows(connection, target, rule, table, guard);
        if (observed.count != expected.verifiedRows || !observed.sha256.equals(expected.rowsSha256))
            throw fail("CROSS_DATABASE_ROUTE_PLAN_ROWS_CHANGED");
    }

    private static Rows rows(Connection c, PipelineConfig.Target target, TableRouting.Rule rule, TableSchema table,
                             RepairConnectionGuard guard) throws Exception {
        var digest=MessageDigest.getInstance("SHA-256");
        var dialect = JdbcTargets.dialect(target);
        long bytes=0,count=0;
        try (var query = nativeRoutes(target).scan(c, targetRelation(rule), table, MAX_ROWS + 1)) {
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    if(++count>MAX_ROWS)throw fail("CROSS_DATABASE_ROUTE_SCAN_LIMIT");
                    guard.verify();
                    var row=JdbcTargetRead.readRow(rows,table,target.product,target.productId(),dialect,MAX_ROW_BYTES,guard::verify);
                    byte[] canonical=RowValues.canonical(table,row.values).getBytes(StandardCharsets.UTF_8);
                    if(canonical.length>MAX_ROW_BYTES||(bytes+=canonical.length)>MAX_SCAN_BYTES)throw fail("CROSS_DATABASE_ROUTE_SCAN_LIMIT");
                    digest.update(canonical);
                    digest.update((byte)'\n');
                }
            }
        }
        return new Rows(count,HexFormat.of().formatHex(digest.digest()));
    }

    static JdbcTargetMaintenance.Relation targetRelation(TableRouting.Rule rule) {
        return new JdbcTargetMaintenance.Relation(rule.targetNamespace(), rule.targetTable());
    }

    static JdbcCrossDatabaseRoutes nativeRoutes(PipelineConfig.Target target) {
        return JdbcTargets.requireMaintenance(target.productId()).crossDatabaseRoutes();
    }

    private static String hash(Object value){return Codec.sha256(Codec.encode(value));}
    private static IllegalStateException fail(String code){return new IllegalStateException(code);}
    private static long remaining(long deadline){
        long millis=TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());
        if(millis<1)throw fail("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
        return millis;
    }
}
