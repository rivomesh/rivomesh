package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.api.TargetPreflightAdvisor;
import io.github.rivomesh.api.TargetPreflightAdvisor.*;
import static io.github.rivomesh.api.JdbcWritePermissions.KEYLESS_IDENTITY_COLUMN;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Read-only qualification evidence for existing tables on an explicitly configured GaussDB coordinator. */
public final class GaussDistributionReview {
    private static final int MAX_TABLES = 16;
    private static final int MAX_INDEXES = 32;
    private static final int MAX_TARGETS = 4;
    private static final int MAX_REVIEW_BYTES = 12 * 1024;
    private static final long CATALOG_BUDGET = TimeUnit.SECONDS.toNanos(8);
    private static final Map<String,String> CONNECTION_TIMEOUTS = Map.of("connectTimeout", "3", "socketTimeout", "5");
    private static final String NATIVE_RECOVERY_UNQUALIFIED = "NATIVE_RECOVERY_UNQUALIFIED";

    private static final String RELATION = """
            SELECT t.oid::text, t.relkind::text, t.relpersistence::text, d.pclocatortype::text, d.pcattnum::text
              FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
              LEFT JOIN pg_catalog.pgxc_class d ON d.pcrelid=t.oid
             WHERE n.nspname=? AND t.relname=?
            """;

    private static final String ATTRIBUTES = """
            SELECT a.attnum, a.attname, pg_catalog.has_column_privilege(a.attrelid,a.attnum,'SELECT'),
                   pg_catalog.has_column_privilege(a.attrelid,a.attnum,'INSERT'),
                   pg_catalog.has_column_privilege(a.attrelid,a.attnum,'UPDATE')
              FROM pg_catalog.pg_attribute a
             WHERE a.attrelid=CAST(? AS oid) AND a.attnum>0 AND NOT a.attisdropped
            """;

    private static final String TABLE_GRANTS = """
            SELECT pg_catalog.has_schema_privilege(c.relnamespace,'USAGE'),
                   pg_catalog.has_table_privilege(c.oid,'DELETE'),
                   COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false)
                       OR EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)
              FROM pg_catalog.pg_class c WHERE c.oid=CAST(? AS oid)
            """;

    private static final String SCHEMA_GRANTS = """
            SELECT n.oid IS NOT NULL, pg_catalog.has_schema_privilege(n.oid,'USAGE'),
                   pg_catalog.has_schema_privilege(n.oid,'CREATE'),
                   pg_catalog.has_database_privilege(pg_catalog.current_database(),'CREATE')
              FROM (SELECT CAST(? AS text) AS name) requested
              LEFT JOIN pg_catalog.pg_namespace n ON n.nspname=requested.name
            """;

    private static final String INDEXES = """
            SELECT i.relname, i.relkind::text, am.amname, x.indisunique, x.indisprimary, x.indisvalid,
                   x.indisready, x.indnkeyatts, x.indkey::text,
                   COALESCE(x.indexprs::text,'')='' AND COALESCE(x.indpred::text,'')=''
              FROM pg_catalog.pg_index x JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
              LEFT JOIN pg_catalog.pg_am am ON am.oid=i.relam
             WHERE x.indrelid=CAST(? AS oid) ORDER BY i.relname LIMIT 33
            """;

    private GaussDistributionReview() {}

    public static final class Advisor implements TargetPreflightAdvisor {
        @Override public Map<String, ?> inspect(Task config, List<TableSchema> tables) {
            var reports = new java.util.LinkedHashMap<String, Object>();
            var index = GaussIndexReview.inspect(config.sourceProduct(), config.inlineIndexMetadata(), config.configuredCatalog(), config.targets(), tables);
            if (!index.isEmpty()) reports.put("gaussIndexReview", index);
            var distribution = inspectTargets(config.targets(), tables);
            if (!distribution.isEmpty()) reports.put("gaussDistributionReview", distribution);
            return reports;
        }

        @Override public String cliBlock(Map<String, Object> evidence) {
            return evidence.containsKey("gaussDistributionReview") ? GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED : null;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Usage: GaussDistributionReview <pipeline.yml> <target-id>");
        var loader = java.util.ServiceLoader.load(Tasks.class).findFirst()
                .orElseThrow(() -> new IllegalStateException("TARGET_PREFLIGHT_TASK_LOADER_UNAVAILABLE"));
        var config = loader.load(Path.of(args[0]));
        var target = config.targets().stream().filter(candidate -> candidate.id().equals(args[1])
                && "GAUSSDB".equals(candidate.engine())).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("GAUSSDB_REVIEW_TARGET_REQUIRED"));
        if (!config.inlineIndexMetadata() && !config.configuredCatalog())
            throw new IllegalArgumentException("GAUSSDB_REVIEW_SOURCE_PROFILE_UNAVAILABLE");

        try (var connection = target.open(CONNECTION_TIMEOUTS)) {
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
            var identity = GaussTargetProfile.requireDistributed(connection);
            CatalogReview evidence;
            try (var source = config.openSource("gauss-distribution-review")) {
                evidence = inspectCatalog(connection, target, source.discover());
            }
            connection.rollback();
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(Map.of(
                    "evidence", "READ_ONLY_DISTRIBUTED_CATALOG", "identity", identity, "target", target.id(),
                    "writeGate", GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED, "recovery", NATIVE_RECOVERY_UNQUALIFIED,
                    "review", evidence)));
        }
    }

    static List<TargetReview> inspectTargets(List<Target> targets, List<TableSchema> tables) {
        var reports = new ArrayList<TargetReview>();
        long deadline = System.nanoTime() + CATALOG_BUDGET;
        int bytesLeft = MAX_REVIEW_BYTES;
        for (var target : targets) {
            if (!"GAUSSDB".equals(target.engine())) continue;
            if (reports.size() == MAX_TARGETS) {
                reports.add(failure(target, "REVIEW_LIMITED"));
                break;
            }
            if (System.nanoTime() - deadline >= 0 || bytesLeft < 512) {
                reports.add(failure(target, "REVIEW_LIMITED"));
                break;
            }
            TargetReview report;
            try (var connection = target.open(CONNECTION_TIMEOUTS)) {
                report = inspectTarget(connection, target, tables, deadline, bytesLeft);
            } catch (SQLException unavailable) {
                report = failure(target, "COORDINATOR_UNAVAILABLE");
            }
            if (report == null) continue;
            reports.add(report);
            bytesLeft -= encodedBytes(report) + 1;
        }
        return List.copyOf(reports);
    }

    static TargetReview inspectTarget(Connection db, Target target, List<TableSchema> tables,
                                      long deadline, int budget) throws SQLException {
        db.setReadOnly(true);
        db.setAutoCommit(false);
        try {
            try {
                if ("STANDALONE".equals(GaussTargetProfile.check(db, "GAUSSDB").get("topology"))) return null;
            } catch (IllegalStateException rejected) {
                return failure(target, "GAUSSDB_TARGET_ENGINE_MISMATCH".equals(rejected.getMessage())
                        ? "ENGINE_MISMATCH" : "COORDINATOR_UNAVAILABLE");
            }
            try {
                var review = inspectCatalog(db, target, tables, deadline, budget - 384);
                return new TargetReview(target.id(), "CATALOG_OBSERVED", GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED,
                        NATIVE_RECOVERY_UNQUALIFIED, review);
            } catch (SQLException unavailable) {
                return failure(target, "CATALOG_UNAVAILABLE");
            }
        } finally {
            db.rollback();
        }
    }

    private static TargetReview failure(Target target, String state) {
        return new TargetReview(target.id(), state, GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED,
                NATIVE_RECOVERY_UNQUALIFIED, null);
    }

    record TargetReview(String targetId, String state, String writeGate, String recovery, CatalogReview review) {}
    record CatalogReview(List<TableReview> tables, boolean truncated, String managementSchema, String managementDdl,
                         String receiptDml) {}
    record TableReview(String schema, String table, String catalogState, String locator,
                       List<String> distributionColumns, List<String> rowIdentity, String identityCoverage,
                       String updateAssessment, List<IndexSample> existing, List<IndexProposal> proposed,
                       boolean indexesTruncated, String schemaDdl, String tableDml) {}
    record IndexSample(String name, String kind, String method, boolean unique, boolean primary, boolean valid,
                       boolean ready, boolean simpleKey, List<String> columns) {}
    record IndexProposal(String source, String action, boolean unique, List<String> columns, String distributionAssessment) {}

    static CatalogReview inspectCatalog(Connection connection, Target target, List<TableSchema> tables) throws SQLException {
        return inspectCatalog(connection, target, tables, System.nanoTime() + CATALOG_BUDGET, MAX_REVIEW_BYTES);
    }

    private static CatalogReview inspectCatalog(Connection connection, Target target, List<TableSchema> tables,
                                                long deadline, int budget) throws SQLException {
        target.verifyRoutes(tables);
        var catalog = new Reader(connection, deadline);
        String managementDdl = catalog.schemaDdl(target.metadataSchema());
        var observed = new ArrayList<TableReview>();
        var schemaDdl = new HashMap<String,String>();
        boolean truncated = false;
        int bytesLeft = budget - 256;
        for (var source : tables) {
            var destination = target.resolve(source);
            if (destination == null) continue;
            if (observed.size() >= MAX_TABLES || catalog.expired() || bytesLeft <= 0) {
                truncated = true;
                break;
            }
            String ddl = schemaDdl.get(destination.namespace());
            if (ddl == null) {
                ddl = catalog.schemaDdl(destination.namespace());
                schemaDdl.put(destination.namespace(), ddl);
            }
            var table = catalog.table(destination, source, target, ddl);
            int bytes = encodedBytes(table) + 1;
            if (bytes > bytesLeft) {
                truncated = true;
                break;
            }
            observed.add(table);
            bytesLeft -= bytes;
        }
        return new CatalogReview(List.copyOf(observed), truncated, target.metadataSchema(), managementDdl,
                "DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED");
    }

    private static int encodedBytes(Object value) {
        return Codec.encode(value).getBytes(StandardCharsets.UTF_8).length;
    }

    private record ColumnGrant(String name, boolean select, boolean insert, boolean update) {}

    private record Reader(Connection database, long deadline) {
        boolean expired() { return System.nanoTime() - deadline >= 0; }

        TableReview table(Destination target, TableSchema source, Target configuration,
                          String schemaDdl) throws SQLException {
            List<String> key = source.keyless() ? List.of(KEYLESS_IDENTITY_COLUMN)
                    : source.primaryKey.isEmpty() ? List.copyOf(source.identityKey) : List.copyOf(source.primaryKey);
            String oid, locator, distributionVector;
            try (var query = query(RELATION, target.namespace(), target.table()); var rows = query.executeQuery()) {
                if (!rows.next()) return unavailable(target, key, "TABLE_NOT_PRESENT", schemaDdl);
                if (!"r".equals(rows.getString(2)) || !"p".equals(rows.getString(3)))
                    return unavailable(target, key, "RELATION_TYPE_UNSUPPORTED", schemaDdl);
                oid = rows.getString(1);
                locator = rows.getString(4);
                distributionVector = rows.getString(5);
                if (rows.next()) return unavailable(target, key, "CATALOG_AMBIGUOUS", schemaDdl);
            }
            var grants = attributes(oid);
            var attributes = new HashMap<Integer,String>();
            grants.forEach((number, grant) -> attributes.put(number, grant.name()));
            List<String> distribution = keyColumns(distributionVector, Integer.MAX_VALUE, attributes);
            boolean simpleHash = "H".equals(locator) && !distribution.isEmpty();
            String coverage = simpleHash ? coverage(distribution, key) : "DISTRIBUTION_RULE_UNCONFIRMED";
            String update = simpleHash && source.columns.stream().anyMatch(column -> distribution.contains(column.name))
                    ? "DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN" : "NOT_EXERCISED";
            var existing = indexes(oid, attributes);

            var proposed = new ArrayList<IndexProposal>();
            boolean plansTruncated = false;
            for (var plan : configuration.indexes(source)) {
                if (proposed.size() >= MAX_INDEXES) {
                    plansTruncated = true;
                    break;
                }
                String assessment = "REQUIRES_PLAN".equals(plan.action()) ? plan.reason()
                        : !plan.unique() ? "ORDINARY_NON_UNIQUE" : simpleHash ? coverage(distribution, plan.columns())
                        : "DISTRIBUTION_RULE_UNCONFIRMED";
                proposed.add(new IndexProposal(plan.sourceName(), plan.action(), plan.unique(), List.copyOf(plan.columns()), assessment));
            }
            return new TableReview(target.namespace(), target.table(), simpleHash ? "HASH_COLUMNS_OBSERVED" : "DISTRIBUTION_RULE_UNCONFIRMED",
                    locator, distribution, key, coverage, update, List.copyOf(existing.subList(0, Math.min(MAX_INDEXES, existing.size()))),
                    List.copyOf(proposed), plansTruncated || existing.size() > MAX_INDEXES, schemaDdl,
                    tableDml(oid, source, grants, configuration.snapshotOnly()));
        }

        private String schemaDdl(String schema) throws SQLException {
            try (var query = query(SCHEMA_GRANTS, schema); var rows = query.executeQuery()) {
                if (!rows.next()) return "GRANTS_UNCONFIRMED";
                boolean allowed = rows.getBoolean(1) ? rows.getBoolean(2) && rows.getBoolean(3) : rows.getBoolean(4);
                return allowed ? "GRANTS_OBSERVED" : "GRANTS_MISSING";
            }
        }

        private String tableDml(String oid, TableSchema source, Map<Integer,ColumnGrant> observed,
                                boolean snapshotOnly) throws SQLException {
            boolean incremental = !snapshotOnly;
            try (var query = query(TABLE_GRANTS, oid); var rows = query.executeQuery()) {
                if (!rows.next()) return "GRANTS_UNCONFIRMED";
                if (!rows.getBoolean(1) || incremental && !rows.getBoolean(2)) return "GRANTS_MISSING";
                if (rows.getBoolean(3)) return "ROW_SECURITY_UNCONFIRMED";
            }
            var columns = new HashMap<String,ColumnGrant>();
            observed.values().forEach(grant -> columns.put(grant.name(), grant));
            var needed = new ArrayList<>(source.columns.stream().map(column -> column.name).toList());
            if (source.keyless()) needed.add(KEYLESS_IDENTITY_COLUMN);
            if (!needed.stream().allMatch(columns::containsKey)) return "GRANTS_UNCONFIRMED";
            for (String name : needed) {
                var grant = columns.get(name);
                if (!grant.select() || !grant.insert() || incremental && !name.equals(KEYLESS_IDENTITY_COLUMN) && !grant.update())
                    return "GRANTS_MISSING";
            }
            return "GRANTS_OBSERVED";
        }

        private Map<Integer,ColumnGrant> attributes(String oid) throws SQLException {
            var result = new HashMap<Integer,ColumnGrant>();
            try (var query = query(ATTRIBUTES, oid); var rows = query.executeQuery()) {
                while (rows.next()) result.put(rows.getInt(1),
                        new ColumnGrant(rows.getString(2), rows.getBoolean(3), rows.getBoolean(4), rows.getBoolean(5)));
            }
            return result;
        }

        private List<IndexSample> indexes(String oid, Map<Integer, String> attributes) throws SQLException {
            var result = new ArrayList<IndexSample>();
            try (var query = query(INDEXES, oid); var rows = query.executeQuery()) {
                while (rows.next()) {
                    var columns = keyColumns(rows.getString(9), rows.getInt(8), attributes);
                    String kind = switch (rows.getString(2)) {
                        case "i" -> "ORDINARY";
                        case "G" -> "GLOBAL_SECONDARY";
                        case "I" -> "PARTITION_INDEX";
                        default -> "UNCONFIRMED";
                    };
                    result.add(new IndexSample(rows.getString(1), kind, rows.getString(3), rows.getBoolean(4), rows.getBoolean(5),
                            rows.getBoolean(6), rows.getBoolean(7), rows.getBoolean(10) && !columns.isEmpty(), columns));
                }
            }
            return result;
        }

        private PreparedStatement query(String sql, String... values) throws SQLException {
            if (expired()) throw new SQLException("GAUSSDB_CATALOG_REVIEW_TIMEOUT", "57014");
            var statement = database.prepareStatement(sql);
            try {
                statement.setQueryTimeout(2);
                for (int i = 0; i < values.length; i++) statement.setString(i + 1, values[i]);
                return statement;
            } catch (SQLException failure) {
                statement.close();
                throw failure;
            }
        }
    }

    private static List<String> keyColumns(String vector, int keyCount, Map<Integer, String> attributes) {
        if (vector == null || vector.isBlank() || keyCount <= 0) return List.of();
        String[] words = vector.strip().split("\\s+");
        int limit = keyCount == Integer.MAX_VALUE ? words.length : keyCount;
        if (words.length < limit) return List.of();
        var result = new ArrayList<String>(limit);
        for (int i = 0; i < limit; i++) {
            String column;
            try { column = attributes.get(Integer.parseInt(words[i])); }
            catch (NumberFormatException malformed) { return List.of(); }
            if (column == null || result.contains(column)) return List.of();
            result.add(column);
        }
        return List.copyOf(result);
    }

    private static String coverage(List<String> distribution, List<String> key) {
        return key.containsAll(distribution) ? "INCLUDES_HASH_COLUMNS" : "HASH_COLUMNS_MISSING_FROM_KEY";
    }

    private static TableReview unavailable(Destination target, List<String> key, String code, String schemaDdl) {
        return new TableReview(target.namespace(), target.table(), code, null, List.of(), key,
                "DISTRIBUTION_RULE_UNCONFIRMED", "NOT_EXERCISED", List.of(), List.of(), false, schemaDdl, "GRANTS_UNCONFIRMED");
    }
}
