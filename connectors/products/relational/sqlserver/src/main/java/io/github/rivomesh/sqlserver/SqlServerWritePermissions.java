package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.api.JdbcWritePermissions.ColumnAccess;
import io.github.rivomesh.api.JdbcWritePermissions.Destination;
import io.github.rivomesh.api.JdbcWritePermissions.ReceiptScope;
import io.github.rivomesh.api.TaskScope;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static io.github.rivomesh.api.JdbcWritePermissions.JOB_RECEIPT;
import static io.github.rivomesh.api.JdbcWritePermissions.TABLE_RECEIPT;
import static io.github.rivomesh.api.JdbcWritePermissions.OWNER_RECEIPT;
import static io.github.rivomesh.api.JdbcWritePermissions.receiptAccess;

final class SqlServerWritePermissions {
    private record SqlServerReceiptGrant(Integer select, Integer update) {}

    private final JdbcPermissionReview review;

    private SqlServerWritePermissions(JdbcPermissionReview review) { this.review = review; }

    static final String COLUMN_GRANTS = """
            SELECT c.name, HAS_PERMS_BY_NAME(q.name,'OBJECT','SELECT',c.name,'COLUMN'),
                   HAS_PERMS_BY_NAME(q.name,'OBJECT','UPDATE',c.name,'COLUMN'),
                   HAS_PERMS_BY_NAME(q.name,'OBJECT','INSERT'), HAS_PERMS_BY_NAME(q.name,'OBJECT','DELETE'),
                   CASE WHEN EXISTS (SELECT 1 FROM sys.security_predicates p
                       JOIN sys.security_policies sp ON sp.object_id=p.object_id
                       WHERE p.target_object_id=t.object_id AND sp.is_enabled=1) THEN 1 ELSE 0 END
              FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
              JOIN sys.columns c ON c.object_id=t.object_id
              CROSS APPLY (SELECT QUOTENAME(s.name)+N'.'+QUOTENAME(t.name) AS name) q
             WHERE s.name=? AND t.name=? AND t.is_ms_shipped=0 AND t.is_memory_optimized=0
               AND t.temporal_type=0 AND t.is_filetable=0 AND t.is_node=0 AND t.is_edge=0
            """;

    private static final String SQLSERVER_SCHEMA_BOOTSTRAP = """
            SELECT CASE WHEN s.schema_id IS NULL THEN 0 ELSE 1 END,
                   HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE SCHEMA'),
                   HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE TABLE'),
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name),'SCHEMA','ALTER')
              FROM (VALUES (CAST(? AS nvarchar(128)))) requested(name)
              LEFT JOIN sys.schemas s ON s.name=requested.name
            """;

    static void inspect(Connection db, Destination destination, JdbcPermissionReview review) {
        new SqlServerWritePermissions(review).target(db, destination);
    }

    private void target(Connection db, Destination target) {
        var mode = target.mode();
        sqlServerSchemaBootstrap(db, target.target(), target.metadata());
        sqlServerReceipt(db, target.target(), target.metadata(), JOB_RECEIPT, mode);
        sqlServerReceipt(db, target.target(), target.metadata(), TABLE_RECEIPT, mode);
        Set<String> schemas = new LinkedHashSet<>();
        for (var table : target.relations()) {
            if (!review.available()) return;
            if (schemas.add(table.namespace())) {
                sqlServerSchemaBootstrap(db, target.target(), table.namespace());
                sqlServerReceipt(db, target.target(), table.namespace(), OWNER_RECEIPT, mode);
            }
            if (!review.available()) return;
            sqlServerTable(db, target.target(), table.namespace(), table.table(), table.columns());
        }
    }

    private void sqlServerSchemaBootstrap(Connection db, String target, String schema) {
        if (!review.available()) return;
        review.query(db, target, schema, "TARGET_DDL", SQLSERVER_SCHEMA_BOOTSTRAP, row -> {
            if (!row.next()) return JdbcPermissionReview.catalogUnavailable(target, schema, "TARGET_DDL");
            boolean existing = row.getBoolean(1);
            Integer createSchema = sqlServerGrant(row, 2);
            Integer createTable = sqlServerGrant(row, 3);
            Integer alterSchema = sqlServerGrant(row, 4);
            if (!existing && Integer.valueOf(0).equals(createSchema))
                return new Check(target, schema, "TARGET_DDL", State.BLOCKED, "SQLSERVER_DATABASE_CREATE_SCHEMA_MISSING", "PROVISION_SCHEMA");
            if (Integer.valueOf(0).equals(createTable))
                return new Check(target, schema, "TARGET_DDL", State.BLOCKED, "SQLSERVER_DATABASE_CREATE_TABLE_MISSING", "REVIEW_SCHEMA_GRANTS");
            if (existing && Integer.valueOf(0).equals(alterSchema))
                return new Check(target, schema, "TARGET_DDL", State.BLOCKED, "SQLSERVER_SCHEMA_ALTER_MISSING", "REVIEW_SCHEMA_GRANTS");
            if (createTable == null || (existing ? alterSchema : createSchema) == null)
                return JdbcPermissionReview.catalogUnavailable(target, schema, "TARGET_DDL");
            return new Check(target, schema, "TARGET_DDL", State.OBSERVED,
                    existing ? "SQLSERVER_SCHEMA_CREATE_TABLE_OBSERVED" : "SQLSERVER_SCHEMA_BOOTSTRAP_OBSERVED", null);
        }, schema);
    }

    private void sqlServerReceipt(Connection db, String target, String schema, ReceiptScope receipt, TaskScope.Mode mode) {
        if (!review.available()) return;
        String table = receipt == OWNER_RECEIPT ? JdbcOwnershipLayout.CURRENT_TABLE : SqlServerTargetDialect.INSTANCE.receiptTableName(receipt.suffix());
        String object = schema + "." + table;
        review.query(db, target, object, "RECEIPT_DML", COLUMN_GRANTS, rows -> {
            var columns = new HashMap<String,SqlServerReceiptGrant>();
            Integer insert = null;
            boolean rowSecurity = false;
            while (rows.next()) {
                columns.put(rows.getString(1), new SqlServerReceiptGrant(sqlServerGrant(rows, 2), sqlServerGrant(rows, 3)));
                insert = sqlServerGrant(rows, 4);
                rowSecurity |= rows.getBoolean(6);
            }
            ColumnAccess needed = receiptAccess(receipt, columns.keySet(), mode, true);
            if (!columns.keySet().containsAll(needed.select()) || !columns.keySet().containsAll(needed.insert()))
                return new Check(target, object, "RECEIPT_DML", State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            var grants = new ArrayList<Integer>();
            grants.add(insert);
            for (String column : needed.select()) grants.add(columns.get(column).select());
            for (String column : needed.update()) grants.add(columns.get(column).update());
            if (grants.contains(0))
                return new Check(target, object, "RECEIPT_DML", State.BLOCKED, "RELATION_GRANTS_MISSING", "REVIEW_SQLSERVER_RECEIPT_GRANTS");
            if (grants.contains(null)) return JdbcPermissionReview.catalogUnavailable(target, object, "RECEIPT_DML");
            if (rowSecurity) return new Check(target, object, "RECEIPT_DML", State.UNCONFIRMED, "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
            return new Check(target, object, "RECEIPT_DML", State.OBSERVED, "SQLSERVER_RECEIPT_GRANTS_OBSERVED", null);
        }, schema, table);
    }

    private static Integer sqlServerGrant(ResultSet row, int index) throws SQLException {
        int value = row.getInt(index);
        return row.wasNull() ? null : value;
    }

    private void sqlServerTable(Connection db, String target, String schema, String table, List<String> columns) {
        String object = schema + "." + table;
        String action = "TARGET_DML";
        String remedy = "REVIEW_TARGET_DML";
        review.query(db, target, object, action, COLUMN_GRANTS, rows -> {
            var remaining = new HashSet<>(columns);
            boolean unknown = remaining.isEmpty();
            boolean rowSecurity = false;
            while (rows.next() && !remaining.isEmpty()) {
                if (!remaining.remove(rows.getString(1))) continue;
                for (int i = 2; i <= 5; i++) {
                    int value = rows.getInt(i);
                    if (rows.wasNull()) unknown = true;
                    else if (value != 1) return new Check(target, object, action, State.BLOCKED, "RELATION_GRANTS_MISSING", remedy);
                }
                rowSecurity |= rows.getBoolean(6);
            }
            if (unknown || !remaining.isEmpty()) return new Check(target, object, action, State.UNCONFIRMED,
                    "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            if (rowSecurity) return new Check(target, object, action, State.UNCONFIRMED, "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
            return new Check(target, object, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
        }, schema, table);
    }

}
