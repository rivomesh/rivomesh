package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.api.JdbcWritePermissions;
import io.github.rivomesh.api.TaskScope;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Collectors;

import static io.github.rivomesh.api.JdbcWritePermissions.receiptAccess;

final class OceanBaseWritePermissions implements JdbcWritePermissions {
    private static final String BASE_COLUMNS = """
            SELECT t.TABLE_SCHEMA, t.TABLE_NAME, c.COLUMN_NAME
              FROM information_schema.TABLES t JOIN information_schema.COLUMNS c
                ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
             WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=? AND t.TABLE_TYPE='BASE TABLE'
            """;

    @Override public void inspect(Connection db, Destination destination, JdbcPermissionReview review) {
        if (!review.available()) return;
        String id = destination.target();
        var mode = destination.mode();
        review.record(new Check(id, null, "TARGET_DDL", State.NOT_ATTEMPTED, "OCEANBASE_DDL_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        OceanBaseTargetLayout.Layout layout;
        try {
            layout = OceanBaseTargetLayout.select(db, destination.metadata(), destination.namespaces(), null, null, false);
        } catch (SQLException unavailable) {
            review.record(new Check(id, destination.metadata(), "TARGET_LAYOUT", State.UNCONFIRMED,
                    "OCEANBASE_TARGET_LAYOUT_UNCONFIRMED", "REVIEW_CATALOG"));
            return;
        } catch (IllegalStateException refused) {
            review.record(new Check(id, destination.metadata(), "TARGET_LAYOUT", State.BLOCKED, refused.getMessage(), "REVIEW_CATALOG"));
            return;
        }
        if (layout == OceanBaseTargetLayout.Layout.LEGACY)
            review.record(new Check(id, destination.metadata(), "TARGET_LAYOUT", State.OBSERVED,
                    "OCEANBASE_TARGET_LAYOUT_LEGACY", null));
        inspectTable(review, db, id, destination.metadata(), layout.receipt("job"), "RECEIPT_DML", JOB_RECEIPT, null, mode);
        inspectTable(review, db, id, destination.metadata(), layout.receipt("table"), "RECEIPT_DML", TABLE_RECEIPT, null, mode);
        Set<String> namespaces = new LinkedHashSet<>();
        for (var relation : destination.relations()) {
            if (!review.available()) return;
            if (namespaces.add(relation.namespace()))
                inspectTable(review, db, id, relation.namespace(), layout.ownership(), "RECEIPT_DML", OWNER_RECEIPT, null, mode);
            var fields = new ArrayList<>(relation.columns());
            var update = mode == TaskScope.Mode.SNAPSHOT_ONLY ? Set.<String>of() : new LinkedHashSet<>(fields);
            if (relation.keyless()) fields.add(KEYLESS_IDENTITY_COLUMN);
            inspectTable(review, db, id, relation.namespace(), relation.table(), "TARGET_DML", null,
                    new ColumnAccess(fields, fields, update), mode);
        }
    }

    private static void inspectTable(JdbcPermissionReview review, Connection db, String target, String database, String table, String action,
                                ReceiptScope receipt, ColumnAccess business, TaskScope.Mode mode) {
        if (!review.available()) return;
        String object = database + "." + table;
        String remedy = "REVIEW_TARGET_DML";
        try {
            Set<String> columns = baseColumns(db, database, table);
            ColumnAccess needed = receipt == null ? business : receiptAccess(receipt, columns, mode, true);
            if (!columns.containsAll(needed.select()) || !columns.containsAll(needed.insert()) || !columns.containsAll(needed.update())) {
                review.record(new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG"));
                return;
            }
            String relation = quote(database) + "." + quote(table);
            String selection = needed.select().stream().map(OceanBaseWritePermissions::quote).collect(Collectors.joining(","));
            String inserted = needed.insert().stream().map(OceanBaseWritePermissions::quote).collect(Collectors.joining(","));
            try (var query = db.createStatement()) {
                query.setQueryTimeout(1);
                readPlan(review, query, "SELECT " + selection + " FROM " + relation + " LIMIT 0");
                readPlan(review, query, "EXPLAIN INSERT INTO " + relation + " (" + inserted + ") SELECT " + inserted
                        + " FROM " + relation + " WHERE 1=0");
                if (!needed.update().isEmpty()) {
                    String assignments = needed.update().stream().map(OceanBaseWritePermissions::quote)
                            .map(column -> column + "=" + column).collect(Collectors.joining(","));
                    readPlan(review, query, "EXPLAIN UPDATE " + relation + " SET " + assignments + " WHERE 1=0");
                }
                if (receipt == null && mode != TaskScope.Mode.SNAPSHOT_ONLY)
                    readPlan(review, query, "EXPLAIN DELETE FROM " + relation + " WHERE 1=0");
            }
            review.record(new Check(target, object, action, State.OBSERVED, "OCEANBASE_DML_PLANS_OBSERVED", null));
        } catch (SQLException denied) {
            boolean grantDenied = denied.getErrorCode() == 1142;
            review.record(new Check(target, object, action, grantDenied ? State.BLOCKED : State.UNCONFIRMED,
                    grantDenied ? "RELATION_GRANTS_MISSING" : "OCEANBASE_PLAN_UNCONFIRMED", remedy));
        }
    }

    private static Set<String> baseColumns(Connection db, String database, String table) throws SQLException {
        var columns = new HashSet<String>();
        try (var query = db.prepareStatement(BASE_COLUMNS)) {
            query.setQueryTimeout(1);
            query.setString(1, database);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (database.equals(rows.getString(1)) && table.equals(rows.getString(2))) columns.add(rows.getString(3));
            }
        }
        return columns;
    }

    private static void readPlan(JdbcPermissionReview review, java.sql.Statement query, String sql) throws SQLException {
        if (!review.available()) throw new java.sql.SQLTimeoutException();
        try (var ignored = query.executeQuery(sql)) { /* Observe the plan without reading rows. */ }
    }

    private static String quote(String name) { return "`" + name.replace("`", "``") + "`"; }
}
