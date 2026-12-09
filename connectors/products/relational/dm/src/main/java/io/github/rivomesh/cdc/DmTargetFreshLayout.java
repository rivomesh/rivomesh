package io.github.rivomesh.cdc;

import io.github.rivomesh.PgIdentifier;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcSqlTarget.ReceiptIdentity;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Distinguishes a newly provisioned DM layout from historical or renamed receipts. */
final class DmTargetFreshLayout {
    private static final String JOB = "rm_sink_job";
    private static final String SNAPSHOTS = "rm_sink_table";
    private static final String LEGACY_JOB = "rm3_sink_job";
    private static final String LEGACY_SNAPSHOTS = "rm3_sink_table";
    private static final String ORIGIN = "LAYOUT_ORIGIN";
    private static final String REVIEW_REQUIRED = "DM_TARGET_LAYOUT_REVIEW_REQUIRED";
    static final String ORIGIN_COLUMN = ",layout_origin VARCHAR(16) DEFAULT 'FRESH' NOT NULL";

    private DmTargetFreshLayout() {}

    static boolean select(Connection db, String metadata, ReceiptIdentity identity, Set<String> destinations)
            throws SQLException {
        var catalog = inspect(db, metadata, DmTargetLayoutAdmission.RECEIPT_NAMES);
        if (catalog.has(LEGACY_JOB) || catalog.has(LEGACY_SNAPSHOTS)) {
            if (!catalog.has(LEGACY_JOB) || !catalog.has(LEGACY_SNAPSHOTS)
                    || !matchingReceipt(db, metadata, LEGACY_JOB, identity)) throw refuse();
            DmTargetLayoutAdmission.requireWriterLayout(db, metadata, destinations);
            return false;
        }
        if (catalog.has(JOB)) {
            if (!freshOrigin(db, metadata) || !catalog.names().stream().allMatch(name -> name.equals(JOB) || name.equals(SNAPSHOTS)))
                throw refuse();
            if (!catalog.has(SNAPSHOTS) && hasReceipt(db, metadata)) throw refuse();
        } else if (!catalog.names().isEmpty() || !catalog.authoritative()) {
            throw refuse();
        }
        boolean hasMatchingReceipt = catalog.has(JOB) && matchingReceipt(db, metadata, JOB, identity);
        for (String schema : destinations) {
            boolean hasOwnership = requireOwnership(db, schema);
            if (!hasMatchingReceipt && hasOwnership && hasTaskOwnership(db, schema, identity)) throw refuse();
        }
        return true;
    }

    static boolean requireOwnership(Connection db, String schema) throws SQLException {
        var catalog = inspect(db, schema, List.of(JdbcOwnershipLayout.LEGACY_TABLE, JdbcOwnershipLayout.CURRENT_TABLE));
        boolean current = catalog.has(JdbcOwnershipLayout.CURRENT_TABLE);
        if (catalog.has(JdbcOwnershipLayout.LEGACY_TABLE) || !current && !catalog.authoritative()) throw refuse();
        return current;
    }

    private record Catalog(Set<String> names, boolean authoritative) {
        boolean has(String name) { return names.contains(name); }
    }

    private static Catalog inspect(Connection db, String schema, List<String> names) throws SQLException {
        try {
            return read(db, schema, names, "SYS.SYSOBJECTS", true);
        } catch (SQLException unavailable) {
            if (unavailable.getErrorCode() != -5504) throw unavailable;
            return read(db, schema, names, "SYS.VSYSOBJECTS", false);
        }
    }

    private static Catalog read(Connection db, String schema, List<String> names, String dictionary, boolean unfiltered)
            throws SQLException {
        String parameters = String.join(",", Collections.nCopies(names.size(), "?"));
        var found = new HashSet<String>();
        boolean authoritative = unfiltered;
        try (var query = db.prepareStatement("""
                SELECT CASE WHEN namespace.PID=UID() THEN 1 ELSE 0 END, obj.NAME, obj.SUBTYPE$
                  FROM %1$s namespace
                  LEFT JOIN %1$s obj ON obj.SCHID=namespace.ID AND obj.TYPE$='SCHOBJ' AND obj.NAME IN (%2$s)
                 WHERE namespace.TYPE$='SCH' AND namespace.NAME=?
                """.formatted(dictionary, parameters))) {
            query.setQueryTimeout(5);
            for (int index = 0; index < names.size(); index++) query.setString(index + 1, names.get(index));
            query.setString(names.size() + 1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    authoritative |= rows.getInt(1) == 1;
                    String name = rows.getString(2);
                    if (name != null && (!"UTAB".equals(rows.getString(3)) || !found.add(name))) throw refuse();
                }
            }
        }
        return new Catalog(Set.copyOf(found), authoritative);
    }

    private static boolean freshOrigin(Connection db, String schema) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT DATA_DEFAULT FROM ALL_TAB_COLUMNS WHERE OWNER=? AND TABLE_NAME=? AND COLUMN_NAME=? AND NULLABLE='N'
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, JOB);
            query.setString(3, ORIGIN);
            try (var rows = query.executeQuery()) {
                return rows.next() && "'FRESH'".equals(String.valueOf(rows.getString(1)).strip()) && !rows.next();
            }
        }
    }

    private static boolean matchingReceipt(Connection db, String schema, String table, ReceiptIdentity identity)
            throws SQLException {
        try (var query = db.prepareStatement("SELECT generation FROM " + PgIdentifier.quote(schema) + "." + PgIdentifier.quote(table)
                + " WHERE pipeline_id=? AND subscription_id=? AND fingerprint=?")) {
            query.setQueryTimeout(5);
            query.setString(1, identity.pipelineId());
            query.setString(2, identity.subscriptionId());
            query.setString(3, identity.fingerprint());
            try (var rows = query.executeQuery()) {
                return rows.next() && (identity.generation() == null || identity.generation().equals(rows.getString(1))) && !rows.next();
            }
        }
    }

    private static boolean hasTaskOwnership(Connection db, String schema, ReceiptIdentity identity) throws SQLException {
        try (var query = db.prepareStatement("SELECT 1 FROM " + PgIdentifier.quote(schema) + "." + PgIdentifier.quote(JdbcOwnershipLayout.CURRENT_TABLE)
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            query.setMaxRows(1);
            query.setQueryTimeout(5);
            query.setString(1, identity.pipelineId());
            query.setString(2, identity.subscriptionId());
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static boolean hasReceipt(Connection db, String schema) throws SQLException {
        try (var query = db.prepareStatement("SELECT 1 FROM " + PgIdentifier.quote(schema) + "." + PgIdentifier.quote(JOB))) {
            query.setMaxRows(1);
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static IllegalStateException refuse() {
        return new IllegalStateException(REVIEW_REQUIRED);
    }
}
