package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcOwnershipLayout;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/** Selects one observed physical receipt family in an OceanBase MySQL user tenant. */
final class OceanBaseTargetLayout {
    enum Layout {
        CURRENT("rm_sink_", JdbcOwnershipLayout.CURRENT_TABLE), LEGACY("rm3_sink_", JdbcOwnershipLayout.LEGACY_TABLE);

        private final String prefix;
        private final String ownership;

        Layout(String prefix, String ownership) {
            this.prefix = prefix;
            this.ownership = ownership;
        }

        String receipt(String suffix) { return prefix + suffix; }
        String ownership() { return ownership; }
        io.github.rivomesh.api.JdbcSqlTarget.ReceiptNames names() {
            return new io.github.rivomesh.api.JdbcSqlTarget.ReceiptNames(prefix, ownership, this == CURRENT);
        }
    }

    private record Column(String name, String type, long length, boolean nullable) { }
    private record Shape(List<Column> columns, List<String> primary) { }
    private static final List<String> SUFFIXES = List.of("job", "table", "skip", "repair", "compensation");
    private static final List<String> RECEIPTS = SUFFIXES.stream()
            .flatMap(suffix -> Stream.of(Layout.CURRENT.receipt(suffix), Layout.LEGACY.receipt(suffix))).toList();
    private static final List<String> OWNERS = List.of(Layout.CURRENT.ownership(), Layout.LEGACY.ownership());
    private static final Column PIPELINE = text("pipeline_id", 128, false);
    private static final Column SUBSCRIPTION = text("subscription_id", 128, false);
    private static final Column GENERATION = text("generation", 128, false);
    private static final Shape JOB = new Shape(List.of(PIPELINE, SUBSCRIPTION, text("fingerprint", 64, false), GENERATION,
            number("epoch", "bigint"), number("stream_seq", "bigint"), text("transaction_id", 512, true),
            text("transaction_hash", 64, true)), List.of("pipeline_id", "subscription_id"));
    private static final Shape SNAPSHOT = new Shape(List.of(PIPELINE, SUBSCRIPTION, text("table_id", 64, false),
            number("schema_version", "int"), text("schema_hash", 64, false), text("snapshot_id", 36, true),
            text("snapshot_state", 16, true), number("next_part", "int"), number("row_count", "bigint"),
            text("last_part_hash", 64, true)), List.of("pipeline_id", "subscription_id", "table_id"));
    private static final Shape OWNER = new Shape(List.of(text("table_name", 128, false), PIPELINE, SUBSCRIPTION, GENERATION),
            List.of("table_name"));
    private static final String PREFIX = "OCEANBASE_TARGET_LAYOUT_";

    private OceanBaseTargetLayout() { }

    static Layout select(Connection db, String metadata, Iterable<String> destinations, String pipelineId, String subscriptionId,
                         boolean existingOnly) throws SQLException {
        var receipts = objects(db, metadata, RECEIPTS);
        var management = family(receipts, RECEIPTS, false);
        Layout selected = management;
        var owners = new ArrayList<String>();
        for (String destination : destinations) {
            var ownership = objects(db, destination, OWNERS);
            var ownerFamily = family(ownership, OWNERS, true);
            if (ownerFamily == null) continue;
            if (selected != null && selected != ownerFamily) throw refuse("MIXED");
            selected = ownerFamily;
            String actualName = ownership.get(selected.ownership());
            requireShape(db, destination, actualName, OWNER);
            owners.add(qualified(destination, actualName));
        }
        if (selected == null) selected = Layout.CURRENT;
        String job = receipts.get(selected.receipt("job"));
        String snapshot = receipts.get(selected.receipt("table"));
        if (job != null) requireShape(db, metadata, job, JOB);
        if (snapshot != null) requireShape(db, metadata, snapshot, SNAPSHOT);
        boolean taskKnown = pipelineId != null && subscriptionId != null;
        if (taskKnown && (selected == Layout.LEGACY || !owners.isEmpty())) {
            boolean retainedJob = job != null && hasTaskRow(db, qualified(metadata, job), pipelineId, subscriptionId);
            if (!retainedJob) {
                for (String owner : owners) if (hasTaskRow(db, owner, pipelineId, subscriptionId)) throw refuse("RECEIPT_LOST");
                if (selected == Layout.LEGACY) throw refuse("REBUILD_REQUIRED");
            }
        }
        if (job == null || snapshot == null) {
            if (existingOnly || hasAuxiliary(receipts, selected)
                    || job != null && hasAnyRows(db, qualified(metadata, job))
                    || snapshot != null && hasAnyRows(db, qualified(metadata, snapshot)))
                throw refuse("RECEIPT_LOST");
        }
        return selected;
    }

    static void requireOwnership(Connection db, String namespace, Layout expected) throws SQLException {
        var owners = objects(db, namespace, OWNERS);
        var observed = family(owners, OWNERS, true);
        if (observed != null && observed != expected) throw refuse("MIXED");
        if (observed != null) requireShape(db, namespace, owners.get(observed.ownership()), OWNER);
    }

    private static Layout family(Map<String, String> objects, List<String> reserved, boolean ownership) {
        Layout found = null;
        for (String name : reserved) {
            if (!objects.containsKey(name)) continue;
            Layout next = (ownership ? name.equals(Layout.LEGACY.ownership()) : name.startsWith(Layout.LEGACY.prefix))
                    ? Layout.LEGACY : Layout.CURRENT;
            if (found != null && next != found) throw refuse("MIXED");
            found = next;
        }
        return found;
    }

    private static boolean hasAuxiliary(Map<String, String> receipts, Layout selected) {
        return SUFFIXES.subList(2, SUFFIXES.size()).stream().anyMatch(name -> receipts.containsKey(selected.receipt(name)));
    }

    private static Map<String, String> objects(Connection db, String namespace, List<String> names) throws SQLException {
        String marks = String.join(",", java.util.Collections.nCopies(names.size(), "?"));
        var result = new TreeMap<String, String>();
        String sql = "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE,ENGINE,@@lower_case_table_names FROM information_schema.TABLES"
                + " WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (" + marks + ")";
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            for (int index = 0; index < names.size(); index++) query.setString(index + 2, names.get(index));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String database = rows.getString(1);
                    String actual = rows.getString(2);
                    boolean folded = rows.getInt(5) != 0;
                    String name = folded ? actual.toLowerCase(Locale.ROOT) : actual;
                    if (!(folded ? namespace.equalsIgnoreCase(database) : namespace.equals(database)) || !names.contains(name)) continue;
                    if (!"BASE TABLE".equals(rows.getString(3)) || !"InnoDB".equalsIgnoreCase(rows.getString(4))
                            || result.putIfAbsent(name, actual) != null) throw refuse("OBJECT_INVALID");
                }
            }
        }
        return result;
    }

    private static void requireShape(Connection db, String namespace, String table, Shape expected) throws SQLException {
        var columns = new ArrayList<Column>();
        try (var query = db.prepareStatement("""
                SELECT COLUMN_NAME,DATA_TYPE,CHARACTER_MAXIMUM_LENGTH,IS_NULLABLE
                FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
                AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?)
                ORDER BY ORDINAL_POSITION
                """)) {
            bind(query, namespace, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String type = rows.getString(2);
                    columns.add(new Column(rows.getString(1), "integer".equals(type) ? "int" : type, rows.getLong(3),
                            "YES".equals(rows.getString(4))));
                }
            }
        }
        if (!expected.columns().equals(columns)) throw refuse("OBJECT_SHAPE_INVALID");
        var primary = new ArrayList<String>();
        try (var query = db.prepareStatement("""
                SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
                WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND CONSTRAINT_NAME='PRIMARY'
                AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?)
                ORDER BY ORDINAL_POSITION
                """)) {
            bind(query, namespace, table);
            try (var rows = query.executeQuery()) { while (rows.next()) primary.add(rows.getString(1)); }
        }
        if (!expected.primary().equals(primary)) throw refuse("OBJECT_SHAPE_INVALID");
    }

    private static void bind(java.sql.PreparedStatement query, String namespace, String table) throws SQLException {
        query.setQueryTimeout(5);
        query.setString(1, namespace);
        query.setString(2, table);
        query.setString(3, namespace);
        query.setString(4, table);
    }

    private static boolean hasAnyRows(Connection db, String object) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT 1 FROM " + object + " LIMIT 1")) { return rows.next(); }
        }
    }

    private static boolean hasTaskRow(Connection db, String object, String pipeline, String subscription) throws SQLException {
        String sql = "SELECT 1 FROM " + object + " WHERE pipeline_id=? AND subscription_id=?"
                + " AND BINARY pipeline_id=BINARY ? AND BINARY subscription_id=BINARY ? LIMIT 1";
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, pipeline);
            query.setString(2, subscription);
            query.setString(3, pipeline);
            query.setString(4, subscription);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static Column text(String name, long length, boolean nullable) { return new Column(name, "varchar", length, nullable); }
    private static Column number(String name, String type) { return new Column(name, type, 0, false); }
    private static String quote(String identifier) { return "`" + identifier.replace("`", "``") + "`"; }

    private static String qualified(String schema, String object) { return quote(schema) + "." + quote(object); }
    private static IllegalStateException refuse(String reason) { return new IllegalStateException(PREFIX + reason); }
}
