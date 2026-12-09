package io.github.rivomesh;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.api.JdbcWritePermissions;
import io.github.rivomesh.api.TaskScope;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Predicate;

/** Grant observation for PostgreSQL-protocol products with projected relation catalogs. */
public final class PgColumnWritePermissions implements JdbcWritePermissions {
    private static final String DESTINATION_SCHEMA = """
            SELECT n.oid IS NOT NULL, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
                   pg_catalog.has_schema_privilege(n.oid, 'CREATE'),
                   pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CREATE')
              FROM (VALUES (CAST(? AS text))) requested(name)
              LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = requested.name
            """;

    private static final String PROJECTED_TARGET_COLUMNS = """
            SELECT %s, pg_catalog.has_schema_privilege(n.oid,'USAGE'),
                   %s, pg_catalog.has_table_privilege(c.oid,'DELETE'), a.attname,
                   pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT'),
                   pg_catalog.has_column_privilege(c.oid,a.attnum,'INSERT'),
                   pg_catalog.has_column_privilege(c.oid,a.attnum,'UPDATE')
              FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid
              LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
             WHERE n.nspname=? AND c.relname=?
            """;

    private final String query;
    private final Predicate<Connection> catalogSupported;
    private final boolean receiptRequiresUpdateGrant;

    public PgColumnWritePermissions(String eligibleRelation, String rowSecurityRefusal,
                                    Predicate<Connection> catalogSupported, boolean receiptRequiresUpdateGrant) {
        query = PROJECTED_TARGET_COLUMNS.formatted(eligibleRelation, rowSecurityRefusal);
        this.catalogSupported = catalogSupported;
        this.receiptRequiresUpdateGrant = receiptRequiresUpdateGrant;
    }

    @Override public void inspect(Connection db, Destination destination, JdbcPermissionReview review) {
        if (!review.available()) return;
        boolean supported = catalogSupported.test(db);
        String relationQuery = supported ? query : null;
        String schemaQuery = supported ? DESTINATION_SCHEMA : null;
        String id = destination.target(), metadata = destination.metadata();
        TaskScope.Mode mode = destination.mode();
        schema(review, db, id, metadata, schemaQuery);
        inspectTable(review, db, relationQuery, id, metadata, PgWireReceiptSchema.receiptName(JOB_RECEIPT.suffix()),
                "RECEIPT_DML", JOB_RECEIPT, null, mode, receiptRequiresUpdateGrant);
        inspectTable(review, db, relationQuery, id, metadata, PgWireReceiptSchema.receiptName(TABLE_RECEIPT.suffix()),
                "RECEIPT_DML", TABLE_RECEIPT, null, mode, receiptRequiresUpdateGrant);
        Set<String> schemas = new LinkedHashSet<>();
        for (var relation : destination.relations()) {
            if (!review.available()) return;
            String namespace = relation.namespace();
            if (schemas.add(namespace)) {
                schema(review, db, id, namespace, schemaQuery);
                inspectTable(review, db, relationQuery, id, namespace, JdbcOwnershipLayout.CURRENT_TABLE,
                        "RECEIPT_DML", OWNER_RECEIPT, null, mode, receiptRequiresUpdateGrant);
            }
            var projected = new ArrayList<>(relation.columns());
            var update = mode == TaskScope.Mode.SNAPSHOT_ONLY ? Set.<String>of() : Set.copyOf(projected);
            if (relation.keyless()) projected.add(KEYLESS_IDENTITY_COLUMN);
            inspectTable(review, db, relationQuery, id, namespace, relation.table(), "TARGET_DML", null,
                    new ColumnAccess(projected, projected, update), mode, false);
        }
    }

    private static void schema(JdbcPermissionReview review, Connection db, String target, String schema, String query) {
        review.query(db, target, schema, "TARGET_DDL", query,
                row -> JdbcPermissionReview.schemaOutcome(target, schema, row), schema);
    }

    private record ColumnGrant(boolean select, boolean insert, boolean update) {}

    private static void inspectTable(JdbcPermissionReview review, Connection db, String query, String target,
                                     String schema, String table, String action, ReceiptScope receipt,
                                     ColumnAccess business, TaskScope.Mode mode, boolean receiptRequiresUpdateGrant) {
        if (!review.available()) return;
        String object = schema + "." + table;
        review.query(db, target, object, action, query, rows -> {
            if (!rows.next() || !rows.getBoolean(1))
                return new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            boolean schemaUsage = rows.getBoolean(2);
            String rowSecurity = rows.getString(3);
            boolean deletes = rows.getBoolean(4);
            var fields = new HashMap<String, ColumnGrant>();
            do {
                fields.put(rows.getString(5), new ColumnGrant(rows.getBoolean(6), rows.getBoolean(7), rows.getBoolean(8)));
            } while (rows.next());
            var needed = receipt == null ? business : JdbcWritePermissions.receiptAccess(receipt, fields.keySet(), mode, !receiptRequiresUpdateGrant);
            if (!fields.keySet().containsAll(needed.select()) || !fields.keySet().containsAll(needed.insert())
                    || !fields.keySet().containsAll(needed.update()))
                return new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            if (!schemaUsage || receipt == null && mode != TaskScope.Mode.SNAPSHOT_ONLY && !deletes
                    || !needed.select().stream().allMatch(column -> fields.get(column).select())
                    || !needed.insert().stream().allMatch(column -> fields.get(column).insert())
                    || !needed.update().stream().allMatch(column -> fields.get(column).update()))
                return new Check(target, object, action, State.BLOCKED, "RELATION_GRANTS_MISSING", "REVIEW_TARGET_DML");
            if (receiptRequiresUpdateGrant && fields.values().stream().noneMatch(ColumnGrant::update))
                return new Check(target, object, action, State.BLOCKED, "RECEIPT_ROW_LOCK_GRANT_MISSING", "REVIEW_TARGET_DML");
            if (rowSecurity != null) return new Check(target, object, action, State.UNCONFIRMED, rowSecurity, "REVIEW_ROW_SECURITY");
            return new Check(target, object, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
        }, schema, table);
    }
}
