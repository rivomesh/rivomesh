package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.api.JdbcHashPartitions;
import io.github.rivomesh.api.JdbcHashReshape;
import io.github.rivomesh.api.JdbcReaderAdmission;
import io.github.rivomesh.api.JdbcRouteMaintenance;
import io.github.rivomesh.api.JdbcStagedHashLayout;
import io.github.rivomesh.api.JdbcStagedHashLayout.Range;
import io.github.rivomesh.api.JdbcStagedHashLayout.Stage;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Coordinates a reviewed, resumable two-to-four hash resize on a dedicated database. */
public final class StagedHashReshape {
    private static final int RANGE_ROWS = 4_096, MAX_ROWS = 320_000, MAX_PLAN_BYTES = 32 * 1024;
    private static final long MAX_RANGE_BYTES = 8L << 20, MAX_BYTES = 512L << 20, MAX_RELATION_BYTES = 1L << 30;

    record Review(int version, JdbcReaderAdmission.Identity target, String operation, String previousOperation,
                  String originalFingerprint, String candidateFingerprint, HashRekeyMaintenance.Checkpoint checkpoint,
                  Topology original, List<Range> ranges) {}
    record Topology(JdbcHashPartitions.Layout layout, String parentObjects, String allObjects, String priorProof) {}
    record Progress(String approval, Stage stage, int copied, JdbcHashPartitions.Layout published, String publishedObjects) {}
    private record Context(PipelineConfig before, PipelineConfig after, RouteCutover.RouteChange routes,
                           JdbcJournal.Settings storage, String guardUrl, String original, String candidate,
                           JdbcReaderAdmission admission, JdbcHashPartitions partitions,
                           JdbcRouteMaintenance nativeRoutes, JdbcStagedHashLayout staging) {}
    private record Cut(RouteCutover.Move move, PipelineConfig.Target sink, Topology topology, boolean applied,
                       Journal.SnapshotState snapshot, HashRekeyMaintenance.Checkpoint checkpoint) {}

    private StagedHashReshape() {}

    public static Map<String, Object> review(PipelineConfig before, PipelineConfig after, String operation,
                                             String previousOperation, Path file) throws Exception {
        var context = context(before, after);
        try (var guard = open(context, context.guardUrl()); var db = open(context, context.storage().url);
             var journal = JdbcJournal.openReview(context.storage(), db)) {
            var target = context.admission().inspect(db);
            context.admission().review(guard, target, operation, previousOperation);
            context.staging().begin(db);
            var cut = cut(db, context, journal);
            if (cut.applied() || readProgress(db, context, cut) != null) throw refused("ORIGINAL_REQUIRED");
            var stage = stageNamespace(target, operation);
            if (context.staging().stageExists(db, stage)) throw refused("STAGE_CHANGED");
            requireAvailable(db, context, cut.move());
            var ranges = reviewRows(context.staging(), db, cut.move());
            var plan = new Review(1, target, operation, previousOperation, context.original(), context.candidate(),
                    cut.checkpoint(), cut.topology(), ranges);
            db.rollback();
            String document = Codec.encode(plan);
            CrossDatabaseRoutePlan.writeNew(file, document.getBytes(StandardCharsets.UTF_8));
            return Map.of("code", reshapeCode("REVIEWED"), "operation", operation, "sha256", Codec.sha256(document),
                    "rows", totalRows(ranges), "ranges", ranges.size(), "sequence", cut.checkpoint().sequence());
        }
    }

    public static Map<String, Object> apply(PipelineConfig before, PipelineConfig after, Path file, String approval,
                                           boolean abort) throws Exception {
        var context = context(before, after);
        var plan = readPlan(file, approval, context);
        var request = new JdbcReaderAdmission.Request(plan.target(), plan.operation(), plan.previousOperation(), approval);
        var namespace = stageNamespace(plan.target(), plan.operation());
        var result = context.admission().execute(request, () -> open(context, context.guardUrl()),
                () -> open(context, context.storage().url),
                (db, recovering) -> execute(db, context, plan, approval, namespace, abort), 15_000);
        return Map.of("code", reshapeCode(result.decision().name()), "operation", plan.operation(),
                "replay", result.replay(), "rows", totalRows(plan.ranges()), "sequence", plan.checkpoint().sequence());
    }

    private static JdbcReaderAdmission.Decision execute(Connection db, Context ctx, Review plan, String approval,
                                                            String namespace, boolean abort) throws Exception {
        var journal = JdbcJournal.openReview(ctx.storage(), db);
        ctx.staging().begin(db);
        var initial = cut(db, ctx, journal);
        requireCut(plan, initial);
        var old = readProgress(db, ctx, initial);
        var leaves = nativeRelations(stageLeaves(namespace, initial.move()));
        if (initial.applied()) {
            requirePublished(db, ctx, plan, approval, namespace, initial, old);
            finish(db);
            return JdbcReaderAdmission.Decision.APPLIED;
        }
        requireAvailable(db, ctx, initial.move());
        if (old != null) verifyStage(db, ctx, plan, approval, namespace, initial, leaves, old);
        else if (ctx.staging().stageExists(db, namespace)) throw refused("STAGE_CHANGED");

        if (abort) {
            requireRows(ctx.staging(), db, primary(initial.move().before()), initial.move(), plan.ranges());
            if (old != null) {
                ctx.staging().dropStage(db, namespace, leaves);
                setProgress(db, ctx, initial, old, null);
            }
            finish(db);
            return JdbcReaderAdmission.Decision.ORIGINAL;
        }

        var progress = old;
        if (progress == null) {
            requireRows(ctx.staging(), db, primary(initial.move().before()), initial.move(), plan.ranges());
            progress = new Progress(approval, ctx.staging().createStage(db, namespace, JdbcHashShards.relation(initial.move().before()),
                    initial.move().beforeShards().key(), leaves), 0, null, null);
            setProgress(db, ctx, initial, null, progress);
        }
        db.commit();

        for (int index = progress.copied(); index < plan.ranges().size(); index++) {
            ctx.staging().begin(db);
            var current = cut(db, ctx, journal);
            requireOriginal(plan, current);
            if (!progress.equals(readProgress(db, ctx, current))
                    || !progress.stage().equals(ctx.staging().stageIdentity(db, namespace, leaves))) throw refused("STAGE_CHANGED");
            Long after = index == 0 ? null : plan.ranges().get(index - 1).last();
            var approved = plan.ranges().get(index);
            requireRange(ctx.staging(), db, primary(current.move().before()), current.move(), after, approved);
            ctx.staging().copy(db, JdbcHashShards.relation(current.move().before()), current.move().beforeShards().key(),
                    current.move().table().columns.stream().map(column -> column.name).toList(), leaves, after, approved.last());
            requireRange(ctx.staging(), db, leaves, current.move(), after, approved);
            ctx.staging().appendRange(db, namespace, index, Codec.encode(approved));
            var advanced = new Progress(approval, progress.stage(), index + 1, null, null);
            setProgress(db, ctx, current, progress, advanced);
            db.commit();
            progress = advanced;
        }

        ctx.staging().begin(db);
        var current = cut(db, ctx, journal);
        requireOriginal(plan, current);
        if (!progress.equals(readProgress(db, ctx, current))) throw refused("STAGE_CHANGED");
        verifyStage(db, ctx, plan, approval, namespace, current, leaves, progress);
        requireRows(ctx.staging(), db, primary(current.move().before()), current.move(), plan.ranges());
        publish(db, ctx, journal, current, namespace, leaves, progress);
        finish(db);
        return JdbcReaderAdmission.Decision.APPLIED;
    }

    private static Context context(PipelineConfig before, PipelineConfig after) {
        var routes = RouteCutover.routeChange(before, after);
        if (!before.supportsLegacyTask(LegacyTaskFeature.HASH_ROUTING) || routes.before().size() != 1) throw refused("PROFILE_UNSUPPORTED");
        var a = routes.before().values().iterator().next();
        var b = routes.after().get(a.id);
        if (!a.explicitTablesOnly || !b.explicitTablesOnly || a.tableRoutes.size() != 1 || b.tableRoutes.size() != 1)
            throw refused("PROFILE_UNSUPPORTED");
        var old = a.tableRoutes.getFirst();
        var next = b.tableRoutes.getFirst();
        if (old.shardKey() == null || !old.shardKey().equals(next.shardKey())
                || !Integer.valueOf(2).equals(old.shardCount()) || !Integer.valueOf(4).equals(next.shardCount())
                || old.shardSchemas() != null || next.shardSchemas() != null) throw refused("PROFILE_UNSUPPORTED");
        var storage = before.existingJournalSettings();
        if (!storage.url.equals(after.existingJournalSettings().url)) throw refused("DEDICATED_DIRECT_DATABASE_REQUIRED");
        var maintenance = JdbcTargets.requireMaintenance(a.productId());
        var partitions = maintenance.hashPartitions();
        var staging = partitions.reshape().staged();
        String guardUrl = staging.guardUrl(storage.driver, storage.url);
        return new Context(before, after, routes, storage, guardUrl, before.fingerprint(), after.fingerprint(),
                maintenance.readerAdmission(), partitions, maintenance.routes(), staging);
    }

    private static Connection open(Context ctx, String url) throws SQLException {
        return JdbcConnections.open(ctx.storage().driver, url, ctx.storage().username, ctx.storage().password,
                ctx.staging().connectionOptions());
    }

    private static void finish(Connection db) throws SQLException {
        db.commit();
        db.setAutoCommit(true);
    }

    private static Cut cut(Connection db, Context ctx, JdbcJournal journal) throws Exception {
        var state = journal.locked(db);
        var fingerprint = (String) state.get("fingerprint");
        boolean applied = ctx.candidate().equals(fingerprint);
        if (!applied && !ctx.original().equals(fingerprint)) throw refused("CUT_CHANGED");
        if (state.get("owner") != null && (long)state.get("lease") > journal.now(db)) throw refused("STOP_WORKER_REQUIRED");
        if (!"RUNNING".equals(state.get("state")) && !"OPERATOR_PAUSED".equals(state.get("errorCode")))
            throw refused("DRAIN_REQUIRED");
        long sequence = (long)state.get("next") - 1, epoch = (long)state.get("epoch");
        var move = RouteCutover.plannedMove(journal.currentSchemas(db), ctx.routes().before(), ctx.routes().after(), true);
        var activeShards = applied ? move.afterShards() : move.beforeShards();
        if (!move.reshape() || move.table().columns.size() > 8 || !move.table().primaryKey.equals(List.of(activeShards.key())))
            throw refused("PROFILE_UNSUPPORTED");
        var key = move.table().columns.get(move.table().column(activeShards.key()));
        if (key.type != TableSchema.Type.INT64 || key.nullable || key.sourceType == null
                || !key.sourceType.matches("(?i)bigint(?:\\([0-9]+\\))?")) throw refused("PROFILE_UNSUPPORTED");
        journal.verifyIdentity(db, fingerprint, ctx.before().subscribers());
        var sub = journal.subscription(db, move.targetId(), true);
        var snapshot = journal.snapshot(db, "source", move.table().id, true);
        if ((long)state.get("normalized") != sequence || sub.acknowledged != sequence || !"RUNNING".equals(sub.state)
                || snapshot == null || !"COMPLETE".equals(snapshot.state)) throw refused("DRAIN_REQUIRED");
        String generation = (String)state.get("generation");
        var config = applied ? ctx.after() : ctx.before();
        var activeTargets = applied ? ctx.routes().after() : ctx.routes().before();
        var sink = activeTargets.get(move.targetId());
        RouteCutover.verifyTargetCuts(db, config, activeTargets, move, snapshot, generation, sequence, epoch);
        ctx.nativeRoutes().lock(db, JdbcHashShards.relation(move.before()), true);
        for (var leaf : activeShards.partitions()) ctx.nativeRoutes().lock(db, JdbcHashShards.relation(leaf), true);
        var relations = RouteCutover.verifiedRelations(db, config, sink, move.table(), move.before(), activeShards, generation);
        var reshape = ctx.partitions().reshape();
        reshape.requireProfile(db, relations.ids(), MAX_RELATION_BYTES);
        var cut = new HashRekeyMaintenance.Checkpoint(move.table().id, generation, snapshot.snapshotId, sequence,
                epoch, Codec.sha256(Objects.toString(state.get("captured"), "")));
        String prior = reshape.priorProof(db, JdbcHashShards.receiptTable(sink),
                reshapeCut(ctx, move, cut), relations.layout());
        return new Cut(move, sink, new Topology(relations.layout(),
                ctx.nativeRoutes().objectFingerprint(db, List.of(relations.ids().getFirst())),
                ctx.nativeRoutes().objectFingerprint(db, relations.ids()), prior), applied, snapshot, cut);
    }

    private static JdbcHashReshape.Cut reshapeCut(Context ctx, RouteCutover.Move move,
                                                       HashRekeyMaintenance.Checkpoint cut) {
        return new JdbcHashReshape.Cut(ctx.before().pipelineId, move.targetId(), cut.table(), cut.generation(),
                cut.snapshot(), cut.sequence(), cut.epoch(), ctx.original(), ctx.candidate());
    }

    private static void requireCut(Review plan, Cut cut) {
        if (!plan.checkpoint().equals(cut.checkpoint())
                || !plan.original().parentObjects().equals(cut.topology().parentObjects())) throw refused("CUT_CHANGED");
        if (!cut.applied()) requireOriginal(plan, cut);
    }

    private static void requireOriginal(Review plan, Cut cut) {
        if (cut.applied() || !plan.checkpoint().equals(cut.checkpoint())
                || !plan.original().equals(cut.topology())) throw refused("CUT_CHANGED");
    }

    private static String stageNamespace(JdbcReaderAdmission.Identity target, String operation) {
        return "_rm_hash_stage_" + Codec.sha256(Codec.encode(List.of(target.systemId(), target.databaseOid(), operation))).substring(0, 32);
    }

    private static List<TableRouting.Destination> stageLeaves(String stage, RouteCutover.Move move) {
        return move.afterShards().partitions().stream().map(leaf -> new TableRouting.Destination(stage, leaf.table())).toList();
    }

    private static JdbcStagedHashLayout.ProgressKey progressKey(Context ctx, Cut cut) {
        return new JdbcStagedHashLayout.ProgressKey(
                JdbcHashShards.receiptTable(cut.sink()),
                ctx.before().pipelineId, cut.move().targetId(), cut.checkpoint().table());
    }

    private static Progress readProgress(Connection db, Context ctx, Cut cut) throws Exception {
        String raw = ctx.staging().progress(db, progressKey(ctx, cut));
        if (raw == null) return null;
        var decoded = Codec.JSON.readValue(raw, Progress.class);
        if (!Codec.encode(decoded).equals(raw)) throw refused("STAGE_CHANGED");
        return decoded;
    }

    private static void setProgress(Connection db, Context ctx, Cut cut, Progress previous, Progress next)
            throws SQLException {
        ctx.staging().setProgress(db, progressKey(ctx, cut),
                previous == null ? null : Codec.encode(previous), next == null ? null : Codec.encode(next));
    }

    private static void requireAvailable(Connection db, Context ctx, RouteCutover.Move move) throws SQLException {
        for (var leaf : move.afterShards().partitions().subList(2, 4))
            if (ctx.partitions().exists(db, JdbcHashShards.relation(leaf))) throw refused("DESTINATION_EXISTS");
    }

    private static void verifyStage(Connection db, Context ctx, Review plan, String approval, String namespace, Cut cut,
                                    List<Relation> leaves, Progress progress) throws Exception {
        if (!approval.equals(progress.approval()) || progress.published() != null || progress.publishedObjects() != null
                || progress.copied() < 0 || progress.copied() > plan.ranges().size()
                || !ctx.staging().stageIdentity(db, namespace, leaves).equals(progress.stage())) throw refused("STAGE_CHANGED");
        Long after = null;
        var actual = ctx.staging().ranges(db, namespace, plan.ranges().size() + 1);
        if (actual.size() != progress.copied()) throw refused("RANGE_RECEIPT_CHANGED");
        for (int index = 0; index < actual.size(); index++) {
            var expected = plan.ranges().get(index);
            var recorded = actual.get(index);
            if (recorded.number() != index || !Codec.encode(expected).equals(recorded.evidence()))
                throw refused("RANGE_RECEIPT_CHANGED");
            requireRange(ctx.staging(), db, leaves, cut.move(), after, expected);
            after = expected.last();
        }
        requireEmptyAfter(ctx.staging(), db, leaves, cut.move(), after);
    }

    private static void publish(Connection db, Context ctx, JdbcJournal journal, Cut cut, String namespace,
                                List<Relation> leaves, Progress progress) throws Exception {
        var move = cut.move();
        var candidate = ctx.routes().after().get(move.targetId());
        String generation = cut.checkpoint().generation();
        String ownership = JdbcTargets.dialect(candidate).ownershipTable();
        for (var leaf : move.afterShards().partitions().subList(2, 4))
            TargetOwnership.claim(db, leaf.namespace(), leaf.table(), ctx.before().pipelineId, move.targetId(),
                    generation, ownership);

        ctx.staging().publish(db, namespace, JdbcHashShards.relation(move.before()),
                nativeRelations(move.beforeShards().partitions()), leaves, nativeRelations(move.afterShards().partitions()),
                leaf -> TargetOwnership.lockAndVerify(db, leaf.schema(), leaf.name(), ctx.before().pipelineId,
                        move.targetId(), generation, ownership));
        var shards = new JdbcHashShards(ctx.after().targetSettings(candidate, generation));
        var layout = shards.observe(db, move.after(), move.afterShards());
        var reshape = ctx.partitions().reshape();
        reshape.requireProfile(db, layout.relationIds(), MAX_RELATION_BYTES);
        if (!layout.relationIds().subList(1, 5).equals(progress.stage().leaves())
                || !ctx.nativeRoutes().objectFingerprint(db, List.of(layout.relationIds().getFirst())).equals(cut.topology().parentObjects()))
            throw refused("STAGE_CHANGED");
        shards.updateLayoutReceipt(db, cut.checkpoint().table(), cut.topology().layout(), layout);
        var id = reshapeCut(ctx, move, cut.checkpoint());
        reshape.clearPriorProof(db, JdbcHashShards.receiptTable(candidate), id, cut.topology().priorProof());
        setProgress(db, ctx, cut, progress, new Progress(progress.approval(), progress.stage(), progress.copied(),
                layout, ctx.nativeRoutes().objectFingerprint(db, layout.relationIds())));
        if (TargetReceiptFingerprints.replace(db, candidate, new Scope(ctx.before().pipelineId, move.targetId()),
                ctx.original(), ctx.candidate()) != 1
                || Sql.execute(db, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                + " WHERE pipeline_id=? AND fingerprint=?", ctx.candidate(), ctx.before().pipelineId, ctx.original()) != 1)
            throw refused("CUT_CHANGED");
        RouteCutover.verifyTargetCuts(db, ctx.after(), ctx.routes().after(), move, cut.snapshot(), generation,
                cut.checkpoint().sequence(), cut.checkpoint().epoch());
    }

    private static void requirePublished(Connection db, Context ctx, Review plan, String approval, String namespace, Cut cut,
                                          Progress progress) throws Exception {
        if (progress == null || !approval.equals(progress.approval()) || progress.stage() == null
                || progress.copied() != plan.ranges().size() || !cut.topology().layout().equals(progress.published())
                || !cut.topology().allObjects().equals(progress.publishedObjects())
                || !cut.topology().layout().relationIds().subList(1, 5).equals(progress.stage().leaves())
                || ctx.staging().stageExists(db, namespace)) throw refused("PUBLICATION_CHANGED");
        requireRows(ctx.staging(), db, primary(cut.move().after()), cut.move(), plan.ranges());
    }

    private static List<Relation> primary(TableRouting.Destination relation) {
        return List.of(JdbcHashShards.relation(relation));
    }

    private static List<Relation> nativeRelations(List<TableRouting.Destination> relations) {
        return relations.stream().map(JdbcHashShards::relation).toList();
    }

    private static List<Range> reviewRows(JdbcStagedHashLayout staging, Connection db, RouteCutover.Move move) throws SQLException {
        var result = new ArrayList<Range>();
        Long after = null;
        while (true) {
            var range = staging.observeRange(db, primary(move.before()), move.beforeShards().key(), after, null,
                    RANGE_ROWS, MAX_RANGE_BYTES, 256 << 10);
            if (range.rows() == 0) break;
            result.add(range);
            if (totalRows(result) > MAX_ROWS || result.stream().mapToLong(Range::bytes).sum() > MAX_BYTES)
                throw refused("COPY_LIMIT");
            after = range.last();
        }
        if (totalRows(result) <= 100_000 && result.stream().mapToLong(Range::bytes).sum() <= (128L << 20))
            throw refused("USE_ATOMIC_RESIZE");
        return List.copyOf(result);
    }

    private static void requireRows(JdbcStagedHashLayout staging, Connection db, List<Relation> relation, RouteCutover.Move move, List<Range> ranges)
            throws SQLException {
        Long after = null;
        for (var range : ranges) {
            requireRange(staging, db, relation, move, after, range);
            after = range.last();
        }
        requireEnd(staging, db, relation, move, ranges);
    }

    private static void requireRange(JdbcStagedHashLayout staging, Connection db, List<Relation> relation, RouteCutover.Move move,
                                     Long after, Range expected) throws SQLException {
        if (!expected.equals(staging.observeRange(db, relation, move.beforeShards().key(), after, expected.last(),
                RANGE_ROWS, MAX_RANGE_BYTES, 256 << 10))) throw refused("RANGE_ROWS_CHANGED");
    }

    private static void requireEnd(JdbcStagedHashLayout staging, Connection db, List<Relation> relation, RouteCutover.Move move, List<Range> ranges)
            throws SQLException {
        requireEmptyAfter(staging, db, relation, move, ranges.getLast().last());
    }

    private static void requireEmptyAfter(JdbcStagedHashLayout staging, Connection db, List<Relation> relation, RouteCutover.Move move, Long after)
            throws SQLException {
        if (staging.hasRowsAfter(db, relation, move.beforeShards().key(), after)) throw refused("RANGE_ROWS_CHANGED");
    }

    private static long totalRows(List<Range> ranges) { return ranges.stream().mapToLong(Range::rows).sum(); }

    private static Review readPlan(Path path, String approval, Context ctx) throws Exception {
        try (var input = Files.newInputStream(path)) {
            var bytes = input.readNBytes(MAX_PLAN_BYTES + 1);
            String document = new String(bytes, StandardCharsets.UTF_8);
            if (bytes.length > MAX_PLAN_BYTES || !Codec.sha256(document).equals(approval)) throw refused("APPROVAL_CHANGED");
            var plan = Codec.JSON.readValue(document, Review.class);
            if (plan == null || plan.version() != 1 || !Codec.encode(plan).equals(document)
                    || !ctx.original().equals(plan.originalFingerprint()) || !ctx.candidate().equals(plan.candidateFingerprint())
                    || plan.original() == null || plan.checkpoint() == null || plan.ranges() == null || plan.ranges().isEmpty()
                    || plan.ranges().size() > (MAX_ROWS + RANGE_ROWS - 1) / RANGE_ROWS) throw refused("APPROVAL_CHANGED");
            Long previous = null;
            for (var range : plan.ranges()) {
                if (range == null || range.rows() < 1 || range.rows() > RANGE_ROWS || range.bytes() < 1
                        || range.bytes() > MAX_RANGE_BYTES || range.sha256() == null || !range.sha256().matches("[a-f0-9]{64}")
                        || previous != null && previous >= range.last()) throw refused("APPROVAL_CHANGED");
                previous = range.last();
            }
            long total = totalRows(plan.ranges()), size = plan.ranges().stream().mapToLong(Range::bytes).sum();
            if (total > MAX_ROWS || size > MAX_BYTES || (total <= 100_000 && size <= (128L << 20))) throw refused("APPROVAL_CHANGED");
            if (plan.target() != null) ctx.admission().validateIdentity(plan.target());
            return plan;
        }
    }

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException(reshapeCode(reason));
    }

    private static String reshapeCode(String result) {
        return LegacyJdbcOperations.name("stagedReshapeCodePrefix", "STAGED_RESHAPE") + "_" + result;
    }
}
