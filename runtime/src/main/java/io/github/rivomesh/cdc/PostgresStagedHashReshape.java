package io.github.rivomesh.cdc;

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
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static io.github.rivomesh.cdc.PostgresHashShards.qualified;

/** Dedicated-database, explicitly reviewed, resumable two-to-four PostgreSQL hash resize. */
public final class PostgresStagedHashReshape {
    private static final String DRIVER = "org.postgresql.Driver";
    private static final Pattern DIRECT_URL = Pattern.compile(
            "jdbc:postgresql://([A-Za-z0-9.-]+(?::[0-9]{1,5})?)/([A-Za-z_][A-Za-z0-9_]{0,62})(\\?sslmode=(?:disable|require|verify-ca|verify-full))?");
    private static final int RANGE_ROWS = 4_096, MAX_ROWS = 320_000, MAX_PLAN_BYTES = 32 * 1024;
    private static final long MAX_RANGE_BYTES = 8L << 20, MAX_BYTES = 512L << 20, MAX_RELATION_BYTES = 1L << 30;
    private static final String STAGE_FIELD = "route_staged_reshape", BOUND = "_rivomesh_stage_bound";
    private static final String RANGES = "copy_ranges";

    record Range(long last, long rows, long bytes, String sha256) {}
    record Review(int version, PostgresRekeyAdmission.Identity target, String operation, String previousOperation,
                  String originalFingerprint, String candidateFingerprint, PostgresHashRekeyMaintenance.Checkpoint checkpoint,
                  Topology original, List<Range> ranges) {}
    record Topology(PostgresHashShards.Layout layout, String parentObjects, String allObjects, String priorProof) {}
    record Stage(List<String> leaves, String schemaOid, String receiptsOid, String leafObjects) {}
    record Progress(String approval, Stage stage, int copied, PostgresHashShards.Layout published, String publishedObjects) {}
    private record Context(PipelineConfig before, PipelineConfig after, PostgresRouteCutover.RouteChange routes,
                           JdbcJournal.Settings storage, String guardUrl, String original, String candidate) {}
    private record Cut(PostgresRouteCutover.Move move, PipelineConfig.Target sink, Topology topology, boolean applied,
                       Journal.SnapshotState snapshot, PostgresHashRekeyMaintenance.Checkpoint checkpoint) {}

    private PostgresStagedHashReshape() {}

    public static Map<String, Object> review(PipelineConfig before, PipelineConfig after, String operation,
                                             String previousOperation, Path file) throws Exception {
        var context = context(before, after);
        try (var guard = open(context, context.guardUrl()); var db = open(context, context.storage().url);
             var journal = JdbcJournal.openForPostgresReview(context.storage(), db)) {
            var target = PostgresRekeyAdmission.inspect(db);
            PostgresRekeyAdmission.review(guard, target, operation, previousOperation);
            begin(db);
            var cut = cut(db, context, journal);
            if (cut.applied() || readProgress(db, context, cut) != null) throw refused("ORIGINAL_REQUIRED");
            var stage = stageNamespace(target, operation);
            if (schemaOid(db, stage) != null) throw refused("STAGE_CHANGED");
            requireAvailable(db, cut.move());
            var ranges = reviewRows(db, cut.move());
            var plan = new Review(1, target, operation, previousOperation, context.original(), context.candidate(),
                    cut.checkpoint(), cut.topology(), ranges);
            db.rollback();
            String document = Codec.encode(plan);
            PostgresCrossDatabaseRoutePlan.writeNew(file, document.getBytes(StandardCharsets.UTF_8));
            return Map.of("code", "POSTGRES_STAGED_RESHAPE_REVIEWED", "operation", operation, "sha256", Codec.sha256(document),
                    "rows", totalRows(ranges), "ranges", ranges.size(), "sequence", cut.checkpoint().sequence());
        }
    }

    public static Map<String, Object> apply(PipelineConfig before, PipelineConfig after, Path file, String approval,
                                           boolean abort) throws Exception {
        var context = context(before, after);
        var plan = readPlan(file, approval, context);
        var request = new PostgresRekeyAdmission.Request(plan.target(), plan.operation(), plan.previousOperation(), approval);
        var namespace = stageNamespace(plan.target(), plan.operation());
        var result = PostgresRekeyAdmission.execute(request, () -> open(context, context.guardUrl()),
                () -> open(context, context.storage().url),
                (db, recovering) -> execute(db, context, plan, approval, namespace, abort), 15_000);
        return Map.of("code", "POSTGRES_STAGED_RESHAPE_" + result.decision(), "operation", plan.operation(),
                "replay", result.replay(), "rows", totalRows(plan.ranges()), "sequence", plan.checkpoint().sequence());
    }

    private static PostgresRekeyAdmission.Decision execute(Connection db, Context ctx, Review plan, String approval,
                                                            String namespace, boolean abort) throws Exception {
        var journal = JdbcJournal.openForPostgresReview(ctx.storage(), db);
        begin(db);
        var initial = cut(db, ctx, journal);
        requireCut(plan, initial);
        var old = readProgress(db, ctx, initial);
        var leaves = stageLeaves(namespace, initial.move());
        if (initial.applied()) {
            requirePublished(db, plan, approval, namespace, initial, old);
            finish(db);
            return PostgresRekeyAdmission.Decision.APPLIED;
        }
        requireAvailable(db, initial.move());
        if (old != null) verifyStage(db, plan, approval, namespace, initial, leaves, old);
        else if (schemaOid(db, namespace) != null) throw refused("STAGE_CHANGED");

        if (abort) {
            requireRows(db, qualified(initial.move().before()), initial.move(), plan.ranges());
            if (old != null) {
                dropStage(db, namespace, leaves);
                setProgress(db, ctx, initial, old, null);
            }
            finish(db);
            return PostgresRekeyAdmission.Decision.ORIGINAL;
        }

        var progress = old;
        if (progress == null) {
            requireRows(db, qualified(initial.move().before()), initial.move(), plan.ranges());
            progress = new Progress(approval, createStage(db, namespace, initial.move(), leaves), 0, null, null);
            setProgress(db, ctx, initial, null, progress);
        }
        db.commit();

        for (int index = progress.copied(); index < plan.ranges().size(); index++) {
            begin(db);
            var current = cut(db, ctx, journal);
            requireOriginal(plan, current);
            if (!progress.equals(readProgress(db, ctx, current))
                    || !progress.stage().equals(stageIdentity(db, namespace, leaves))) throw refused("STAGE_CHANGED");
            Long after = index == 0 ? null : plan.ranges().get(index - 1).last();
            var approved = plan.ranges().get(index);
            requireRange(db, qualified(current.move().before()), current.move(), after, approved);
            copy(db, current.move(), leaves, after, approved.last());
            requireRange(db, union(leaves), current.move(), after, approved);
            if (Sql.execute(db, "INSERT INTO " + rangeTable(namespace) + " VALUES (?,?)", index, Codec.encode(approved)) != 1)
                throw refused("RANGE_RECEIPT_CHANGED");
            var advanced = new Progress(approval, progress.stage(), index + 1, null, null);
            setProgress(db, ctx, current, progress, advanced);
            db.commit();
            progress = advanced;
        }

        begin(db);
        var current = cut(db, ctx, journal);
        requireOriginal(plan, current);
        if (!progress.equals(readProgress(db, ctx, current))) throw refused("STAGE_CHANGED");
        verifyStage(db, plan, approval, namespace, current, leaves, progress);
        requireRows(db, qualified(current.move().before()), current.move(), plan.ranges());
        publish(db, ctx, journal, current, namespace, leaves, progress);
        finish(db);
        return PostgresRekeyAdmission.Decision.APPLIED;
    }

    private static Context context(PipelineConfig before, PipelineConfig after) {
        var routes = PostgresRouteCutover.routeChange(before, after);
        if (!"MYSQL".equals(before.effectiveSourceType()) || routes.before().size() != 1) throw refused("PROFILE_UNSUPPORTED");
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
        var match = DIRECT_URL.matcher(storage.url);
        if (!DRIVER.equals(storage.driver) || !match.matches() || "postgres".equals(match.group(2))
                || !storage.url.equals(after.existingJournalSettings().url)) throw refused("DEDICATED_DIRECT_DATABASE_REQUIRED");
        String guardUrl = "jdbc:postgresql://" + match.group(1) + "/postgres" + Objects.toString(match.group(3), "");
        return new Context(before, after, routes, storage, guardUrl, before.fingerprint(), after.fingerprint());
    }

    private static Connection open(Context ctx, String url) throws SQLException {
        return JdbcConnections.open(DRIVER, url, ctx.storage().username, ctx.storage().password,
                Map.of("connectTimeout", "5", "socketTimeout", "25"));
    }

    private static void begin(Connection db) throws SQLException {
        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("SET LOCAL search_path=pg_catalog");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL statement_timeout='20s'");
            sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("SET LOCAL work_mem='8MB'");
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL DateStyle='ISO, MDY'");
            sql.execute("SET LOCAL extra_float_digits=3");
        }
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
        var move = PostgresRouteCutover.plannedMove(journal.currentSchemas(db), ctx.routes().before(), ctx.routes().after(), true);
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
        PostgresRouteCutover.verifyTargetCuts(db, config, activeTargets, move, snapshot, generation, sequence, epoch);
        PostgresRouteCutover.lockPhysicalTable(db, qualified(move.before()), true);
        for (var leaf : activeShards.partitions()) PostgresRouteCutover.lockPhysicalTable(db, qualified(leaf), true);
        var relations = PostgresRouteCutover.verifiedRelations(db, config, sink, move.table(), move.before(), activeShards, generation);
        PostgresHashReshape.requireProfile(db, relations.ids(), MAX_RELATION_BYTES);
        var cut = new PostgresHashRekeyMaintenance.Checkpoint(move.table().id, generation, snapshot.snapshotId, sequence,
                epoch, Codec.sha256(Objects.toString(state.get("captured"), "")));
        String prior = PostgresHashReshape.priorProof(db, receipt(sink), reshapeCut(ctx, move, cut), relations.layout());
        return new Cut(move, sink, new Topology(relations.layout(),
                PostgresRouteCutover.renameObjects(db, List.of(relations.ids().getFirst())),
                PostgresRouteCutover.renameObjects(db, relations.ids()), prior), applied, snapshot, cut);
    }

    private static PostgresHashReshape.Cut reshapeCut(Context ctx, PostgresRouteCutover.Move move,
                                                       PostgresHashRekeyMaintenance.Checkpoint cut) {
        return new PostgresHashReshape.Cut(ctx.before().pipelineId, move.targetId(), cut.table(), cut.generation(),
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

    private static String stageNamespace(PostgresRekeyAdmission.Identity target, String operation) {
        return "_rm_hash_stage_" + Codec.sha256(Codec.encode(List.of(target.systemId(), target.databaseOid(), operation))).substring(0, 32);
    }

    private static List<TableRouting.Destination> stageLeaves(String stage, PostgresRouteCutover.Move move) {
        return move.afterShards().partitions().stream().map(leaf -> new TableRouting.Destination(stage, leaf.table())).toList();
    }

    private static String receipt(PipelineConfig.Target target) { return PostgresRouteCutover.renameReceiptTable(target); }

    private static Progress readProgress(Connection db, Context ctx, Cut cut) throws Exception {
        String sql = "SELECT pg_catalog.to_jsonb(r)->>? FROM " + receipt(cut.sink()) +
                " r WHERE pipeline_id=? AND subscription_id=? AND table_id=? FOR UPDATE";
        try (var query = db.prepareStatement(sql)) {
            query.setString(1, STAGE_FIELD);
            query.setString(2, ctx.before().pipelineId);
            query.setString(3, cut.move().targetId());
            query.setString(4, cut.checkpoint().table());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("STAGE_CHANGED");
                String raw = rows.getString(1);
                if (raw == null) return null;
                var decoded = Codec.JSON.readValue(raw, Progress.class);
                if (!Codec.encode(decoded).equals(raw)) throw refused("STAGE_CHANGED");
                return decoded;
            }
        }
    }

    private static void setProgress(Connection db, Context ctx, Cut cut, Progress previous, Progress next) throws SQLException {
        String table = receipt(cut.sink());
        if (previous == null) Sql.execute(db, "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS " + STAGE_FIELD + " VARCHAR(4096)");
        if (Sql.execute(db, "UPDATE " + table + " SET " + STAGE_FIELD + "=? WHERE pipeline_id=? AND subscription_id=?"
                        + " AND table_id=? AND " + STAGE_FIELD + " IS NOT DISTINCT FROM ?",
                next == null ? null : Codec.encode(next), ctx.before().pipelineId, cut.move().targetId(),
                cut.checkpoint().table(), previous == null ? null : Codec.encode(previous)) != 1)
            throw refused("STAGE_CHANGED");
    }

    private static void requireAvailable(Connection db, PostgresRouteCutover.Move move) throws SQLException {
        for (var leaf : move.afterShards().partitions().subList(2, 4))
            if (PostgresHashShards.exists(db, leaf)) throw refused("DESTINATION_EXISTS");
    }

    private static String rangeTable(String namespace) { return Sql.pg(namespace) + "." + Sql.pg(RANGES); }

    private static Stage createStage(Connection db, String namespace, PostgresRouteCutover.Move move,
                                     List<TableRouting.Destination> leaves) throws SQLException {
        String parent = qualified(move.before());
        String key = Sql.pg(move.beforeShards().key());
        try (var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + Sql.pg(namespace));
            sql.execute("CREATE TABLE " + rangeTable(namespace) + " (number INTEGER PRIMARY KEY, evidence VARCHAR(512) NOT NULL)");
            for (int i = 0; i < leaves.size(); i++) {
                String leaf = qualified(leaves.get(i));
                sql.execute("CREATE TABLE " + leaf + " (LIKE " + parent + " INCLUDING ALL)");
                sql.execute("ALTER TABLE " + leaf + " ADD CONSTRAINT " + Sql.pg(BOUND)
                        + " CHECK (pg_catalog.satisfies_hash_partition(" + moveSafeParentOid(db, move.before())
                        + "::pg_catalog.oid,4," + i + "," + key + "))");
            }
        }
        return stageIdentity(db, namespace, leaves);
    }

    private static String schemaOid(Connection db, String namespace) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT oid::text, nspowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user) AND nspacl IS NULL
                  FROM pg_catalog.pg_namespace WHERE nspname=?
                """)) {
            query.setString(1, namespace);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                if (!rows.getBoolean(2)) throw refused("STAGE_CHANGED");
                return rows.getString(1);
            }
        }
    }

    private static String moveSafeParentOid(Connection db, TableRouting.Destination relation) throws SQLException {
        return relationOid(db, qualified(relation), "p");
    }

    private static String relationOid(Connection db, String relation, String kind) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT c.oid::text FROM pg_catalog.pg_class c
                 WHERE c.oid=pg_catalog.to_regclass(?) AND c.relkind=?::"char" AND c.relpersistence='p'
                   AND c.relowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user)
                   AND c.relacl IS NULL AND NOT c.relrowsecurity AND NOT c.relispartition
                   AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid)
                """)) {
            query.setString(1, relation);
            query.setString(2, kind);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("STAGE_CHANGED");
                return rows.getString(1);
            }
        }
    }

    private static Stage stageIdentity(Connection db, String namespace,
                                       List<TableRouting.Destination> leaves) throws SQLException {
        String oid = schemaOid(db, namespace);
        if (oid == null) throw refused("STAGE_CHANGED");
        var ids = new ArrayList<String>();
        for (var leaf : leaves) ids.add(relationOid(db, qualified(leaf), "r"));
        String rangesOid = relationOid(db, rangeTable(namespace), "r");
        var sealed = new ArrayList<>(ids);
        sealed.add(rangesOid);
        return new Stage(List.copyOf(ids), oid, rangesOid, PostgresRouteCutover.renameObjects(db, sealed));
    }

    private static void verifyStage(Connection db, Review plan, String approval, String namespace, Cut cut,
                                     List<TableRouting.Destination> leaves, Progress progress) throws Exception {
        if (!approval.equals(progress.approval()) || progress.published() != null || progress.publishedObjects() != null || progress.copied() < 0
                || progress.copied() > plan.ranges().size()
                || !stageIdentity(db, namespace, leaves).equals(progress.stage())) throw refused("STAGE_CHANGED");
        String source = union(leaves);
        Long after = null;
        try (var sql = db.createStatement(); var actual = sql.executeQuery(
                "SELECT number,evidence FROM " + rangeTable(namespace) + " ORDER BY number LIMIT " + (plan.ranges().size() + 1))) {
            for (int index = 0; index < progress.copied(); index++) {
                var expected = plan.ranges().get(index);
                if (!actual.next() || actual.getInt(1) != index || !Codec.encode(expected).equals(actual.getString(2)))
                    throw refused("RANGE_RECEIPT_CHANGED");
                requireRange(db, source, cut.move(), after, expected);
                after = expected.last();
            }
            if (actual.next()) throw refused("RANGE_RECEIPT_CHANGED");
        }
        requireEmptyAfter(db, source, cut.move(), after);
    }

    private static void copy(Connection db, PostgresRouteCutover.Move move, List<TableRouting.Destination> leaves,
                             Long after, long last) throws SQLException {
        String parent = qualified(move.before());
        String key = Sql.pg(move.beforeShards().key());
        String fields = move.table().columns.stream().map(column -> Sql.pg(column.name)).collect(Collectors.joining(","));
        String oid = moveSafeParentOid(db, move.before());
        for (int i = 0; i < leaves.size(); i++) {
            String sql = "INSERT INTO " + qualified(leaves.get(i)) + " (" + fields + ") SELECT " + fields + " FROM "
                    + parent + " WHERE " + where(key, after, last) + " AND pg_catalog.satisfies_hash_partition("
                    + oid + "::pg_catalog.oid,4," + i + "," + key + ")";
            try (var query = db.prepareStatement(sql)) {
                bindBounds(query, after, last);
                query.executeUpdate();
            }
        }
    }

    private static void publish(Connection db, Context ctx, JdbcJournal journal, Cut cut, String namespace,
                                List<TableRouting.Destination> leaves, Progress progress) throws Exception {
        var move = cut.move();
        var candidate = ctx.routes().after().get(move.targetId());
        String parent = qualified(move.before());
        String generation = cut.checkpoint().generation();
        for (var leaf : move.afterShards().partitions().subList(2, 4))
            TargetOwnership.claim(db, leaf.namespace(), leaf.table(), ctx.before().pipelineId, move.targetId(),
                    generation, TargetOwnership.CURRENT_TABLE);

        try (var sql = db.createStatement()) {
            for (var leaf : move.beforeShards().partitions())
                sql.execute("ALTER TABLE " + parent + " DETACH PARTITION " + qualified(leaf));
            sql.execute("DROP TABLE " + move.beforeShards().partitions().stream().map(PostgresHashShards::qualified)
                    .collect(Collectors.joining(",")) + " RESTRICT");
            for (int i = 0; i < leaves.size(); i++) {
                var finalLeaf = move.afterShards().partitions().get(i);
                sql.execute("ALTER TABLE " + qualified(leaves.get(i)) + " SET SCHEMA " + Sql.pg(finalLeaf.namespace()));
                sql.execute("ALTER TABLE " + parent + " ATTACH PARTITION " + qualified(finalLeaf)
                        + " FOR VALUES WITH (MODULUS 4,REMAINDER " + i + ")");
                sql.execute("ALTER TABLE " + qualified(finalLeaf) + " DROP CONSTRAINT " + Sql.pg(BOUND));
                TargetOwnership.lockAndVerify(db, finalLeaf.namespace(), finalLeaf.table(), ctx.before().pipelineId,
                        move.targetId(), generation, TargetOwnership.CURRENT_TABLE);
            }
            sql.execute("DROP TABLE " + rangeTable(namespace) + " RESTRICT");
            sql.execute("DROP SCHEMA " + Sql.pg(namespace) + " RESTRICT");
        }
        var shards = new PostgresHashShards(ctx.after().targetSettings(candidate, generation));
        var layout = shards.observe(db, move.after(), move.afterShards());
        PostgresHashReshape.requireProfile(db, layout.relationIds(), MAX_RELATION_BYTES);
        if (!layout.relationIds().subList(1, 5).equals(progress.stage().leaves())
                || !PostgresRouteCutover.renameObjects(db, List.of(layout.relationIds().getFirst())).equals(cut.topology().parentObjects()))
            throw refused("STAGE_CHANGED");
        shards.updateLayoutReceipt(db, cut.checkpoint().table(), cut.topology().layout(), layout);
        var id = reshapeCut(ctx, move, cut.checkpoint());
        PostgresHashReshape.clearPriorProof(db, receipt(candidate), id, cut.topology().priorProof());
        setProgress(db, ctx, cut, progress, new Progress(progress.approval(), progress.stage(), progress.copied(),
                layout, PostgresRouteCutover.renameObjects(db, layout.relationIds())));
        String targetJob = Sql.pg(candidate.metadataSchema) + "." + Sql.pg(PostgresTargetObjectMigration.name("job"));
        if (Sql.execute(db, "UPDATE " + targetJob + " SET fingerprint=? WHERE pipeline_id=? AND subscription_id=? AND fingerprint=?",
                ctx.candidate(), ctx.before().pipelineId, move.targetId(), ctx.original()) != 1
                || Sql.execute(db, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                + " WHERE pipeline_id=? AND fingerprint=?", ctx.candidate(), ctx.before().pipelineId, ctx.original()) != 1)
            throw refused("CUT_CHANGED");
        PostgresRouteCutover.verifyTargetCuts(db, ctx.after(), ctx.routes().after(), move, cut.snapshot(), generation,
                cut.checkpoint().sequence(), cut.checkpoint().epoch());
    }

    private static void dropStage(Connection db, String namespace, List<TableRouting.Destination> leaves) throws SQLException {
        try (var sql = db.createStatement()) {
            sql.execute("DROP TABLE " + leaves.stream().map(PostgresHashShards::qualified).collect(Collectors.joining(","))
                    + "," + rangeTable(namespace) + " RESTRICT");
            sql.execute("DROP SCHEMA " + Sql.pg(namespace) + " RESTRICT");
        }
    }

    private static void requirePublished(Connection db, Review plan, String approval, String namespace, Cut cut,
                                          Progress progress) throws Exception {
        if (progress == null || !approval.equals(progress.approval()) || progress.stage() == null
                || progress.copied() != plan.ranges().size() || !cut.topology().layout().equals(progress.published())
                || !cut.topology().allObjects().equals(progress.publishedObjects())
                || !cut.topology().layout().relationIds().subList(1, 5).equals(progress.stage().leaves())
                || schemaOid(db, namespace) != null) throw refused("PUBLICATION_CHANGED");
        requireRows(db, qualified(cut.move().after()), cut.move(), plan.ranges());
    }

    private static String union(List<TableRouting.Destination> leaves) {
        return "(" + leaves.stream().map(leaf -> "SELECT * FROM " + qualified(leaf)).collect(Collectors.joining(" UNION ALL ")) + ")";
    }

    private static String where(String key, Long after, Long last) {
        if (after == null && last == null) return "TRUE";
        if (after == null) return key + "<=?";
        if (last == null) return key + ">?";
        return key + ">? AND " + key + "<=?";
    }

    private static int bindBounds(java.sql.PreparedStatement query, Long after, Long last) throws SQLException {
        int next = 1;
        if (after != null) query.setLong(next++, after);
        if (last != null) query.setLong(next++, last);
        return next;
    }

    private static Range observeRange(Connection db, String relation, PostgresRouteCutover.Move move,
                                       Long after, Long last) throws SQLException {
        String key = Sql.pg(move.beforeShards().key());
        String sql = """
                WITH slice AS (
                    SELECT %s AS key, pg_catalog.convert_to(pg_catalog.to_jsonb(r)::text,'UTF8') AS value
                    FROM %s r WHERE %s ORDER BY %s LIMIT ?
                )
                SELECT max(key),count(*),COALESCE(sum(octet_length(value)),0),COALESCE(max(octet_length(value)),0),
                    pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(COALESCE(
                    pg_catalog.string_agg(pg_catalog.encode(pg_catalog.sha256(value),'hex'),'' ORDER BY key),''),'UTF8')),'hex')
                FROM slice
                """.formatted(key, relation, where(key, after, last), key);
        try (var query = db.prepareStatement(sql)) {
            query.setInt(bindBounds(query, after, last), last == null ? RANGE_ROWS : RANGE_ROWS + 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getLong(2) > RANGE_ROWS || rows.getLong(3) > MAX_RANGE_BYTES
                        || rows.getLong(4) > (256 << 10)) throw refused("COPY_LIMIT");
                return new Range(rows.getLong(1), rows.getLong(2), rows.getLong(3), rows.getString(5));
            }
        }
    }

    private static List<Range> reviewRows(Connection db, PostgresRouteCutover.Move move) throws SQLException {
        var result = new ArrayList<Range>();
        Long after = null;
        while (true) {
            var range = observeRange(db, qualified(move.before()), move, after, null);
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

    private static void requireRows(Connection db, String relation, PostgresRouteCutover.Move move, List<Range> ranges)
            throws SQLException {
        Long after = null;
        for (var range : ranges) {
            requireRange(db, relation, move, after, range);
            after = range.last();
        }
        requireEnd(db, relation, move, ranges);
    }

    private static void requireRange(Connection db, String relation, PostgresRouteCutover.Move move,
                                     Long after, Range expected) throws SQLException {
        if (!expected.equals(observeRange(db, relation, move, after, expected.last()))) throw refused("RANGE_ROWS_CHANGED");
    }

    private static void requireEnd(Connection db, String relation, PostgresRouteCutover.Move move, List<Range> ranges)
            throws SQLException {
        requireEmptyAfter(db, relation, move, ranges.getLast().last());
    }

    private static void requireEmptyAfter(Connection db, String relation, PostgresRouteCutover.Move move, Long after)
            throws SQLException {
        String key = Sql.pg(move.beforeShards().key());
        try (var query = db.prepareStatement("SELECT 1 FROM " + relation + " r WHERE " + where(key, after, null) + " LIMIT 1")) {
            bindBounds(query, after, null);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw refused("RANGE_ROWS_CHANGED");
            }
        }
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
            return plan;
        }
    }

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException("POSTGRES_STAGED_RESHAPE_" + reason);
    }
}
