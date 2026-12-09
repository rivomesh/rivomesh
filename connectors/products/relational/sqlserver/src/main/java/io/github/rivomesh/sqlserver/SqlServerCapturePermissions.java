package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

final class SqlServerCapturePermissions {
    private final JdbcPermissionReview review;

    private SqlServerCapturePermissions(JdbcPermissionReview review) { this.review = review; }

    record Scope(TableSchema source, String captureInstance, int sourceId, int captureId) {
        String captureTable() { return captureInstance + "_CT"; }
    }

    private static final String SQLSERVER_CAPTURE_COLUMNS = """
            SELECT c.name, HAS_PERMS_BY_NAME(q.name,'OBJECT','SELECT',c.name,'COLUMN'),
                   CASE WHEN EXISTS (SELECT 1 FROM sys.security_predicates p
                       JOIN sys.security_policies sp ON sp.object_id=p.object_id
                       WHERE p.target_object_id=t.object_id AND sp.is_enabled=1) THEN 1 ELSE 0 END
              FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
              JOIN sys.columns c ON c.object_id=t.object_id
              CROSS APPLY (SELECT QUOTENAME(s.name)+N'.'+QUOTENAME(t.name) AS name) q
             WHERE s.name=N'cdc' AND t.name=? AND t.object_id=COALESCE(CONVERT(int,?),t.object_id)
            """;

    private static final String SQLSERVER_FENCE_INSERT = """
            SELECT HAS_PERMS_BY_NAME(QUOTENAME(s.name)+N'.'+QUOTENAME(t.name),'OBJECT','INSERT'),
                   CASE WHEN EXISTS (SELECT 1 FROM sys.security_predicates p
                       JOIN sys.security_policies sp ON sp.object_id=p.object_id
                       WHERE p.target_object_id=t.object_id AND sp.is_enabled=1) THEN 1 ELSE 0 END
              FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
             WHERE s.name=? AND t.name=? AND t.object_id=CONVERT(int,?) AND t.is_tracked_by_cdc=1
            """;

    private static final String SQLSERVER_MAXIMUM_LSN = """
            SELECT CASE WHEN sys.fn_cdc_get_max_lsn()<>0x00000000000000000000 THEN 1 ELSE 0 END
            """;

    private static final String SQLSERVER_MINIMUM_LSN = """
            SELECT CASE WHEN sys.fn_cdc_get_min_lsn(ct.capture_instance)<>0x00000000000000000000 THEN 1 ELSE 0 END,
                   CASE WHEN ct.role_name IS NOT NULL AND USER_NAME()<>N'dbo' AND IS_ROLEMEMBER(ct.role_name)=0
                         AND IS_ROLEMEMBER(N'db_owner')=0 AND IS_SRVROLEMEMBER(N'sysadmin')=0 THEN 1 ELSE 0 END
              FROM cdc.change_tables ct
             WHERE ct.capture_instance=? AND ct.object_id=CONVERT(int,?) AND ct.source_object_id=CONVERT(int,?)
            """;

    static void inspect(Connection db, List<Scope> tables, Scope fence, JdbcPermissionReview review) {
        new SqlServerCapturePermissions(review).source(db, tables, fence);
    }

    private void source(Connection db, List<Scope> tables, Scope fence) {
        if (!review.available()) return;
        review.record(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "SQLSERVER_CDC_NOT_READ", "VERIFY_SQLSERVER_CAPTURE_AND_RESUME"));
        sqlServerMaximumLsn(db);
        sqlServerCaptureColumns(db, "ddl_history", null, List.of("object_id", "ddl_lsn"));
        sqlServerCaptureColumns(db, fence.captureTable(), Integer.toString(fence.captureId()),
                List.of("__$start_lsn", "__$operation", "id"));
        sqlServerFenceInsert(db, fence);
        sqlServerMinimumLsn(db, fence);
        for (var capture : tables) {
            if (!review.available()) return;
            TableSchema table = capture.source();
            sourceTable(db, table);
            var columns = new ArrayList<>(List.of("__$start_lsn", "__$command_id", "__$seqval", "__$operation"));
            for (var column : table.columns) columns.add(column.name);
            sqlServerCaptureColumns(db, capture.captureTable(), Integer.toString(capture.captureId()), columns);
            sqlServerMinimumLsn(db, capture);
        }
    }

    private void sqlServerMaximumLsn(Connection db) {
        if (!review.available()) return;
        review.query(db, null, null, "CDC_POSITION", SQLSERVER_MAXIMUM_LSN, row -> row.next() && row.getBoolean(1)
                ? new Check(null, null, "CDC_POSITION", State.OBSERVED, "SQLSERVER_CDC_MAXIMUM_LSN_OBSERVED", null)
                : new Check(null, null, "CDC_POSITION", State.UNCONFIRMED, "SQLSERVER_CDC_MAXIMUM_LSN_UNAVAILABLE",
                        "VERIFY_SQLSERVER_CAPTURE_AND_RESUME"));
    }

    private void sqlServerMinimumLsn(Connection db, Scope capture) {
        if (!review.available()) return;
        String object = "cdc." + capture.captureTable();
        review.query(db, null, object, "CDC_POSITION", SQLSERVER_MINIMUM_LSN, row -> {
            if (!row.next()) return JdbcPermissionReview.catalogUnavailable(null, object, "CDC_POSITION");
            if (row.getBoolean(1)) return new Check(null, object, "CDC_POSITION", State.OBSERVED,
                    "SQLSERVER_CDC_MINIMUM_LSN_OBSERVED", null);
            if (row.getBoolean(2)) return new Check(null, object, "CDC_POSITION", State.BLOCKED,
                    "SQLSERVER_CDC_GATING_ROLE_MISSING", "REVIEW_SQLSERVER_CDC_GATING_ROLE");
            return new Check(null, object, "CDC_POSITION", State.UNCONFIRMED,
                    "SQLSERVER_CDC_MINIMUM_LSN_UNAVAILABLE", "VERIFY_SQLSERVER_CAPTURE_AND_RESUME");
        }, capture.captureInstance(), Integer.toString(capture.captureId()), Integer.toString(capture.sourceId()));
    }

    private void sqlServerCaptureColumns(Connection db, String table, String objectId, List<String> columns) {
        if (!review.available()) return;
        String object = "cdc." + table;
        review.query(db, null, object, "CDC", SQLSERVER_CAPTURE_COLUMNS, rows -> {
            var remaining = new HashSet<>(columns);
            boolean unknown = false;
            boolean rowSecurity = false;
            while (rows.next() && !remaining.isEmpty()) {
                if (!remaining.remove(rows.getString(1))) continue;
                int permission = rows.getInt(2);
                if (rows.wasNull()) unknown = true;
                else if (permission == 0) return sqlServerCaptureGrant(object, "CDC", permission, false, "REVIEW_SQLSERVER_CDC_SELECT");
                rowSecurity |= rows.getBoolean(3);
            }
            return sqlServerCaptureGrant(object, "CDC", unknown || !remaining.isEmpty() ? null : 1,
                    rowSecurity, "REVIEW_SQLSERVER_CDC_SELECT");
        }, table, objectId);
    }

    private void sqlServerFenceInsert(Connection db, Scope fence) {
        if (!review.available()) return;
        TableSchema source = fence.source();
        String object = source.qualifiedName();
        review.query(db, null, object, "SOURCE_FENCE", SQLSERVER_FENCE_INSERT, row -> {
            if (!row.next()) return sqlServerCaptureGrant(object, "SOURCE_FENCE", null, false, "REVIEW_SQLSERVER_FENCE_INSERT");
            int permission = row.getInt(1);
            boolean unknown = row.wasNull();
            return sqlServerCaptureGrant(object, "SOURCE_FENCE", unknown ? null : permission,
                    row.getBoolean(2), "REVIEW_SQLSERVER_FENCE_INSERT");
        }, source.database, source.name, Integer.toString(fence.sourceId()));
    }

    private static Check sqlServerCaptureGrant(String object, String action, Integer permission, boolean rowSecurity, String remedy) {
        if (permission == null) return new Check(null, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
        if (permission == 0) return new Check(null, object, action, State.BLOCKED, "RELATION_GRANTS_MISSING", remedy);
        if (rowSecurity) return new Check(null, object, action, State.UNCONFIRMED, "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
        return new Check(null, object, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
    }

    private void sourceTable(Connection db, TableSchema table) {
        String object = table.database + "." + table.name;
        String action = "SOURCE_READ";
        String remedy = "REVIEW_SOURCE_SELECT";
        review.query(db, null, object, action, SqlServerWritePermissions.COLUMN_GRANTS, rows -> {
            var remaining = new HashSet<String>();
            for (var column : table.columns) remaining.add(column.name);
            boolean unknown = remaining.isEmpty();
            boolean rowSecurity = false;
            while (rows.next() && !remaining.isEmpty()) {
                if (!remaining.remove(rows.getString(1))) continue;
                int value = rows.getInt(2);
                if (rows.wasNull()) unknown = true;
                else if (value != 1) return new Check(null, object, action, State.BLOCKED, "RELATION_GRANTS_MISSING", remedy);
                rowSecurity |= rows.getBoolean(6);
            }
            if (unknown || !remaining.isEmpty()) return new Check(null, object, action, State.UNCONFIRMED,
                    "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            if (rowSecurity) return new Check(null, object, action, State.UNCONFIRMED, "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
            return new Check(null, object, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
        }, table.database, table.name);
    }

}
