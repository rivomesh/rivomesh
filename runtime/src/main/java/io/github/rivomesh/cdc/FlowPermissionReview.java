package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Read-only permission observations for the relations selected by a flow. */
public final class FlowPermissionReview {
    private static final int MAX_CHECKS = 24;
    private static final long BUDGET_NANOS = TimeUnit.SECONDS.toNanos(3);

    private static final String SOURCE_TABLE = """
            SELECT c.oid IS NOT NULL, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
                   NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a
                       WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                         AND NOT pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT')),
                   c.relrowsecurity
              FROM pg_catalog.pg_namespace n LEFT JOIN pg_catalog.pg_class c
                ON c.relnamespace = n.oid AND c.relname = ? AND c.relkind = 'r'
             WHERE n.nspname = ?
            """;

    private static final String POSTGRES_HISTORICAL_SLOT = """
            SELECT slot_type, database, plugin, temporary, failover, two_phase, active, wal_status, invalidation_reason,
                   restart_lsn IS NOT NULL AND confirmed_flush_lsn IS NOT NULL,
                   confirmed_flush_lsn > CAST(? AS pg_lsn),
                   confirmed_flush_lsn=CAST(? AS pg_lsn) AND restart_lsn<=CAST(? AS pg_lsn)
              FROM pg_catalog.pg_replication_slots WHERE slot_name=?
            """;

    private static final String DESTINATION_TABLE = """
            SELECT %s, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
                   pg_catalog.has_table_privilege(c.oid, 'SELECT')
                     AND pg_catalog.has_table_privilege(c.oid, 'INSERT')
                     AND pg_catalog.has_table_privilege(c.oid, 'UPDATE')
                     AND pg_catalog.has_table_privilege(c.oid, 'DELETE'),
                   %s
              FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
             WHERE c.relname = ? AND n.nspname = ?
            """;

    private static final String POSTGRES_DESTINATION_TABLE = DESTINATION_TABLE.formatted("c.relkind IN ('r', 'p')",
            TargetOwnership.postgresRowSecurity(false));
    private static final String DESTINATION_SCHEMA = """
            SELECT n.oid IS NOT NULL, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
                   pg_catalog.has_schema_privilege(n.oid, 'CREATE'),
                   pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CREATE')
              FROM (VALUES (CAST(? AS text))) requested(name)
              LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = requested.name
            """;

    private static final String MYSQL_INNODB_TABLE = """
            SELECT 1 FROM information_schema.TABLES
             WHERE BINARY TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'
            """;

    private static final String OCEANBASE_BASE_COLUMNS = """
            SELECT t.TABLE_SCHEMA, t.TABLE_NAME, c.COLUMN_NAME
              FROM information_schema.TABLES t JOIN information_schema.COLUMNS c
                ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
             WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=? AND t.TABLE_TYPE='BASE TABLE'
            """;

    private static final String SQLSERVER_COLUMN_GRANTS = """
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

    private static final String SQLSERVER_SCHEMA_BOOTSTRAP = """
            SELECT CASE WHEN s.schema_id IS NULL THEN 0 ELSE 1 END,
                   HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE SCHEMA'),
                   HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE TABLE'),
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name),'SCHEMA','ALTER')
              FROM (VALUES (CAST(? AS nvarchar(128)))) requested(name)
              LEFT JOIN sys.schemas s ON s.name=requested.name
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

    private static final String KINGBASE_TARGET_COLUMNS = PROJECTED_TARGET_COLUMNS.formatted(
            "c.relkind='r' AND c.relpersistence='p'", "CASE WHEN c.relrowsecurity THEN 'ROW_SECURITY_ENABLED' END");
    private static final String OPENGAUSS_TARGET_COLUMNS = PROJECTED_TARGET_COLUMNS.formatted("""
            c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
                AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)
            """.strip(), "CASE WHEN " + TargetOwnership.postgresRowSecurity(true) + " THEN 'ROW_SECURITY_ENABLED' END");
    private static final String GBASE8C_TARGET_COLUMNS = PROJECTED_TARGET_COLUMNS.formatted("""
            c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
                AND COALESCE('orientation=row'=ANY(c.reloptions),false)
            """.strip(), """
            CASE WHEN COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false) THEN 'ROW_SECURITY_ENABLED'
                 WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid) THEN 'ROW_SECURITY_POLICY_PRESENT'
            END
            """.strip());

    // Current checkpoint, snapshot and ownership SQL used by JdbcSink and TargetOwnership.
    private static final ReceiptScope JOB_RECEIPT = new ReceiptScope("job",
            List.of("pipeline_id", "subscription_id", "fingerprint", "generation", "epoch", "stream_seq", "transaction_id", "transaction_hash"),
            List.of("pipeline_id", "subscription_id", "fingerprint", "generation", "epoch", "stream_seq"),
            Set.of("epoch", "stream_seq", "transaction_id", "transaction_hash"));
    private static final ReceiptScope TABLE_RECEIPT = new ReceiptScope("table",
            List.of("pipeline_id", "subscription_id", "table_id", "schema_version", "schema_hash", "snapshot_id", "snapshot_state",
                    "next_part", "row_count", "last_part_hash"),
            List.of("pipeline_id", "subscription_id", "table_id", "schema_version", "schema_hash", "next_part", "row_count"),
            Set.of("snapshot_id", "snapshot_state", "next_part", "row_count", "last_part_hash"));
    private static final List<String> OWNERSHIP_COLUMNS = List.of("table_name", "pipeline_id", "subscription_id", "generation");
    private static final ReceiptScope OWNER_RECEIPT = new ReceiptScope(null, OWNERSHIP_COLUMNS, OWNERSHIP_COLUMNS, Set.of());

    public enum State { OBSERVED, BLOCKED, UNCONFIRMED, NOT_ATTEMPTED }

    public record Check(String target, String object, String action, State state, String evidence, String remedy) {}

    public record SqlServerCaptureScope(TableSchema source, String captureInstance, int sourceId, int captureId) {
        String captureTable() { return captureInstance + "_CT"; }
    }

    public record PostgresSlotScope(String database, String name, String historicalLsn, boolean failover, boolean lineageMatches) {}

    private record ReceiptScope(String suffix, List<String> select, List<String> insert, Set<String> update) {}
    private record ColumnAccess(List<String> select, List<String> insert, Set<String> update) {}
    private record ColumnGrant(boolean select, boolean insert, boolean update) {}
    private record SqlServerReceiptGrant(Integer select, Integer update) {}

    @FunctionalInterface private interface Outcome { Check read(ResultSet row) throws SQLException; }

    private final List<Check> checks = new ArrayList<>();
    private long deadline;
    private boolean truncated;

    public boolean present() { return !checks.isEmpty() || truncated; }

    public Map<String, Object> view() {
        return Map.of("checks", List.copyOf(checks), "truncated", truncated);
    }

    public Check draftSummary(String target) {
        Check pending = null;
        Check observed = null;
        for (Check check : checks) {
            if (!Objects.equals(target, check.target())) continue;
            if (check.state() == State.BLOCKED) return check;
            if (check.state() == State.OBSERVED) observed = check;
            else if (pending == null || pending.state() == State.NOT_ATTEMPTED && check.state() == State.UNCONFIRMED)
                pending = check;
        }
        if (pending != null) return pending;
        if (truncated || observed == null)
            return new Check(target, null, null, State.UNCONFIRMED, "WIZARD_PERMISSION_CHECK_PENDING", null);
        return observed;
    }

    public void postgresSource(Connection db, List<TableSchema> tables, String publication, PostgresSlotScope slot) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        checks.add(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "IDENTIFY_SYSTEM_OBSERVED", "VERIFY_SLOT_AND_RESUME"));
        if (!available()) return;
        checks.add(new Check(null, publication, "CDC_PUBLICATION", State.OBSERVED, "POSTGRESQL_PUBLICATION_SCOPE_OBSERVED", null));
        if (available()) postgresHistoricalSlot(db, slot);
        for (var table : tables) {
            String name = table.database + "." + table.name;
            if (!available()) break;
            inspect(db, null, name, "SOURCE_READ", SOURCE_TABLE,
                    row -> relation(null, name, "SOURCE_READ", row, "REVIEW_SOURCE_SELECT"), table.name, table.database);
        }
    }

    private void postgresHistoricalSlot(Connection db, PostgresSlotScope slot) {
        if (slot == null) {
            checks.add(postgresSlotCheck(null, State.UNCONFIRMED, "POSTGRESQL_RUNTIME_SLOT_NOT_BOUND"));
            return;
        }
        String name = slot.name();
        if (!slot.lineageMatches()) {
            checks.add(postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED"));
            return;
        }
        String lsn = slot.historicalLsn();
        inspect(db, null, name, "CDC_SLOT", POSTGRES_HISTORICAL_SLOT, row -> {
            if (!row.next()) return postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_HISTORICAL_SLOT_REQUIRED");
            if (!"logical".equals(row.getString(1)) || !slot.database().equals(row.getString(2)) || !"pgoutput".equals(row.getString(3))
                    || row.getBoolean(4) || slot.failover() != row.getBoolean(5) || row.getBoolean(6))
                return postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_SLOT_SCOPE_CHANGED");
            String wal = row.getString(8);
            if (row.getString(9) != null || !row.getBoolean(10) || !("reserved".equals(wal) || "extended".equals(wal)))
                return postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_REQUIRED_WAL_UNAVAILABLE");
            if (row.getBoolean(11)) return postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_HISTORICAL_START_NOT_RETAINED");
            if (!row.getBoolean(12)) return postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED");
            if (row.getBoolean(7)) return postgresSlotCheck(name, State.UNCONFIRMED, "POSTGRESQL_SLOT_IN_USE");
            return postgresSlotCheck(name, State.OBSERVED, "POSTGRESQL_HISTORICAL_SLOT_OBSERVED");
        }, lsn, lsn, lsn, name);
    }

    private static Check postgresSlotCheck(String name, State state, String evidence) {
        return new Check(null, name, "CDC_SLOT", state, evidence, state == State.OBSERVED ? null : "VERIFY_SLOT_AND_RESUME");
    }

    public void openGaussDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        pgColumnDestination(db, target, tables, openGaussGrantMode(db) ? OPENGAUSS_TARGET_COLUMNS : null);
    }

    public void kingbaseDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        pgColumnDestination(db, target, tables, KINGBASE_TARGET_COLUMNS);
    }

    public void gbase8cDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        pgColumnDestination(db, target, tables, GBASE8C_TARGET_COLUMNS);
    }

    private void pgColumnDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables, String query) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        String id = target.id;
        var mode = target.effectiveSyncMode();
        if (!available()) return;
        String schemaQuery = query == null ? null : DESTINATION_SCHEMA;
        boolean openGauss = target.product == TargetProduct.OPENGAUSS;
        schema(db, id, target.metadataSchema, schemaQuery);
        pgColumnTable(db, query, id, target.metadataSchema, PostgresTargetObjectMigration.name(JOB_RECEIPT.suffix()),
                "RECEIPT_DML", JOB_RECEIPT, null, mode, openGauss);
        pgColumnTable(db, query, id, target.metadataSchema, PostgresTargetObjectMigration.name(TABLE_RECEIPT.suffix()),
                "RECEIPT_DML", TABLE_RECEIPT, null, mode, openGauss);
        var routing = target.routing();
        Set<String> schemas = new LinkedHashSet<>();
        for (var source : tables) {
            var destination = routing.resolve(source);
            if (destination == null) continue;
            if (!available()) return;
            if (schemas.add(destination.namespace())) {
                schema(db, id, destination.namespace(), schemaQuery);
                pgColumnTable(db, query, id, destination.namespace(), TargetOwnership.CURRENT_TABLE,
                        "RECEIPT_DML", OWNER_RECEIPT, null, mode, openGauss);
            }
            var projected = new ArrayList<>(source.columns.stream().map(column -> column.name).toList());
            var update = mode == PipelineConfig.SyncMode.SNAPSHOT_ONLY ? Set.<String>of() : Set.copyOf(projected);
            if (source.keyless()) projected.add(JdbcSink.ROW_ID);
            pgColumnTable(db, query, id, destination.namespace(), destination.table(), "TARGET_DML", null,
                    new ColumnAccess(projected, projected, update), mode, false);
        }
    }

    private void pgColumnTable(Connection db, String query, String target, String schema, String table, String action,
                               ReceiptScope receipt, ColumnAccess business, PipelineConfig.SyncMode mode, boolean openGaussReceipt) {
        if (!available()) return;
        String object = schema + "." + table;
        inspect(db, target, object, action, query, rows -> {
            if (!rows.next() || !rows.getBoolean(1))
                return new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            boolean schemaUsage = rows.getBoolean(2);
            String rowSecurity = rows.getString(3);
            boolean deletes = rows.getBoolean(4);
            var fields = new HashMap<String, ColumnGrant>();
            do {
                fields.put(rows.getString(5), new ColumnGrant(rows.getBoolean(6), rows.getBoolean(7), rows.getBoolean(8)));
            } while (rows.next());
            var needed = receipt == null ? business : receiptAccess(receipt, fields.keySet(), mode, !openGaussReceipt);
            if (!fields.keySet().containsAll(needed.select()) || !fields.keySet().containsAll(needed.insert())
                    || !fields.keySet().containsAll(needed.update()))
                return new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
            if (!schemaUsage || receipt == null && mode != PipelineConfig.SyncMode.SNAPSHOT_ONLY && !deletes
                    || !needed.select().stream().allMatch(column -> fields.get(column).select())
                    || !needed.insert().stream().allMatch(column -> fields.get(column).insert())
                    || !needed.update().stream().allMatch(column -> fields.get(column).update()))
                return new Check(target, object, action, State.BLOCKED, "RELATION_GRANTS_MISSING", "REVIEW_TARGET_DML");
            // OpenGauss requires UPDATE on at least one column for the writer's SELECT FOR UPDATE.
            if (openGaussReceipt && fields.values().stream().noneMatch(ColumnGrant::update))
                return new Check(target, object, action, State.BLOCKED, "RECEIPT_ROW_LOCK_GRANT_MISSING", "REVIEW_TARGET_DML");
            if (rowSecurity != null) return new Check(target, object, action, State.UNCONFIRMED, rowSecurity, "REVIEW_ROW_SECURITY");
            return new Check(target, object, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
        }, schema, table);
    }

    public void postgresDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        String id = target.id;
        schema(db, id, target.metadataSchema, DESTINATION_SCHEMA);
        for (String name : List.of("job", "table")) {
            if (!available()) return;
            table(db, id, target.metadataSchema, PostgresTargetObjectMigration.name(name), "RECEIPT_DML", POSTGRES_DESTINATION_TABLE);
        }
        var routing = target.routing();
        Set<String> namespaces = new LinkedHashSet<>();
        for (var source : tables) {
            var destination = routing.resolve(source);
            if (destination == null) continue;
            if (!available()) return;
            if (namespaces.add(destination.namespace())) {
                schema(db, id, destination.namespace(), DESTINATION_SCHEMA);
                if (!available()) return;
                table(db, id, destination.namespace(), TargetOwnership.CURRENT_TABLE, "RECEIPT_DML", POSTGRES_DESTINATION_TABLE);
                if (!available()) return;
            }
            table(db, id, destination.namespace(), destination.table(), "TARGET_DML", POSTGRES_DESTINATION_TABLE);
        }
    }

    private static boolean openGaussGrantMode(Connection db) {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(1);
            try (var rows = query.executeQuery("""
                    SELECT datcompatibility FROM pg_catalog.pg_database
                    WHERE datname=pg_catalog.current_database()
                    """)) {
                if (!rows.next()) return false;
                String mode = rows.getString(1);
                return "PG".equals(mode) || "A".equals(mode);
            }
        } catch (SQLException unavailable) {
            return false;
        }
    }

    public void mysqlSource(Connection db, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        checks.add(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "MYSQL_BINLOG_NOT_READ", "VERIFY_BINLOG_AND_RESUME"));
        for (var table : tables) {
            if (!available()) return;
            String scope = table.database + "." + table.name;
            String tableName = mysqlName(table.database, table.name);
            String columns = table.columns.stream().map(column -> Sql.mysql(column.name)).collect(Collectors.joining(","));
            try (var query = db.createStatement()) {
                query.setQueryTimeout(1);
                mysqlReadPlan(query, "SELECT * FROM " + tableName + " LIMIT 0");
                mysqlReadPlan(query, "SELECT " + columns + " FROM " + tableName + " LIMIT 0");
                checks.add(new Check(null, scope, "SOURCE_READ", State.OBSERVED, "MYSQL_SELECT_PLAN_OBSERVED", null));
            } catch (SQLException denied) {
                mysqlFailure(null, scope, "SOURCE_READ", "REVIEW_SOURCE_SELECT", denied);
            }
        }
    }

    public void mysqlDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        checks.add(new Check(target.id, null, "TARGET_DDL", State.NOT_ATTEMPTED, "MYSQL_CREATE_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        if (!available()) return;
        checks.add(new Check(target.id, target.metadataSchema, "RECEIPT_DML", State.NOT_ATTEMPTED,
                "MYSQL_RECEIPTS_NOT_ATTEMPTED", "REVIEW_TARGET_DML"));
        var routing = target.routing();
        for (var source : tables) {
            var destination = routing.resolve(source);
            if (destination == null) continue;
            if (!available()) return;
            String scope = destination.namespace() + "." + destination.table();
            try {
                if (!mysqlInnoDbBaseTable(db, destination)) {
                    checks.add(new Check(target.id, scope, "TARGET_DML", State.UNCONFIRMED,
                            "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG"));
                    continue;
                }
                String tableName = mysqlName(destination.namespace(), destination.table());
                var columns = source.columns.stream().map(column -> Sql.mysql(column.name)).toList();
                String values = String.join(",", java.util.Collections.nCopies(columns.size(), "NULL"));
                String assignments = columns.stream().map(column -> column + "=" + column).collect(Collectors.joining(","));
                try (var query = db.createStatement()) {
                    query.setQueryTimeout(1);
                    mysqlReadPlan(query, "SELECT " + String.join(",", columns) + " FROM " + tableName + " LIMIT 0");
                    mysqlReadPlan(query, "EXPLAIN INSERT INTO " + tableName + " (" + String.join(",", columns) + ") VALUES (" + values + ")");
                    mysqlReadPlan(query, "EXPLAIN UPDATE " + tableName + " SET " + assignments + " WHERE 1=0");
                    mysqlReadPlan(query, "EXPLAIN DELETE FROM " + tableName + " WHERE 1=0");
                }
                checks.add(new Check(target.id, scope, "TARGET_DML", State.OBSERVED, "MYSQL_DML_PLANS_OBSERVED", null));
            } catch (SQLException denied) {
                mysqlFailure(target.id, scope, "TARGET_DML", "REVIEW_TARGET_DML", denied);
            }
        }
    }

    public void oceanBaseDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        String id = target.id;
        var mode = target.effectiveSyncMode();
        checks.add(new Check(id, null, "TARGET_DDL", State.NOT_ATTEMPTED, "OCEANBASE_DDL_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        var routing = target.routing();
        OceanBaseTargetLayout.Layout layout;
        try {
            layout = OceanBaseTargetLayout.select(db, target.metadataSchema, routing.namespaces(), null, null, false);
        } catch (SQLException unavailable) {
            checks.add(new Check(id, target.metadataSchema, "TARGET_LAYOUT", State.UNCONFIRMED,
                    "OCEANBASE_TARGET_LAYOUT_UNCONFIRMED", "REVIEW_CATALOG"));
            return;
        } catch (IllegalStateException refused) {
            checks.add(new Check(id, target.metadataSchema, "TARGET_LAYOUT", State.BLOCKED, refused.getMessage(), "REVIEW_CATALOG"));
            return;
        }
        if (layout == OceanBaseTargetLayout.Layout.LEGACY)
            checks.add(new Check(id, target.metadataSchema, "TARGET_LAYOUT", State.OBSERVED,
                    "OCEANBASE_TARGET_LAYOUT_LEGACY", null));
        oceanBaseTable(db, id, target.metadataSchema, layout.receipt("job"), "RECEIPT_DML", JOB_RECEIPT, null, mode);
        oceanBaseTable(db, id, target.metadataSchema, layout.receipt("table"), "RECEIPT_DML", TABLE_RECEIPT, null, mode);
        Set<String> namespaces = new LinkedHashSet<>();
        for (var source : tables) {
            var destination = routing.resolve(source);
            if (destination == null) continue;
            if (!available()) return;
            if (namespaces.add(destination.namespace()))
                oceanBaseTable(db, id, destination.namespace(), layout.ownership(), "RECEIPT_DML", OWNER_RECEIPT, null, mode);
            var fields = new ArrayList<>(source.columns.stream().map(column -> column.name).toList());
            var update = mode == PipelineConfig.SyncMode.SNAPSHOT_ONLY ? Set.<String>of() : new LinkedHashSet<>(fields);
            if (source.keyless()) fields.add(JdbcSink.ROW_ID);
            oceanBaseTable(db, id, destination.namespace(), destination.table(), "TARGET_DML", null,
                    new ColumnAccess(fields, fields, update), mode);
        }
    }

    private void oceanBaseTable(Connection db, String target, String database, String table, String action,
                                ReceiptScope receipt, ColumnAccess business, PipelineConfig.SyncMode mode) {
        if (!available()) return;
        String object = database + "." + table;
        String remedy = "REVIEW_TARGET_DML";
        try {
            Set<String> columns = oceanBaseBaseColumns(db, database, table);
            ColumnAccess needed = receipt == null ? business : receiptAccess(receipt, columns, mode, true);
            if (!columns.containsAll(needed.select()) || !columns.containsAll(needed.insert()) || !columns.containsAll(needed.update())) {
                checks.add(new Check(target, object, action, State.UNCONFIRMED, "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG"));
                return;
            }
            String relation = mysqlName(database, table);
            String selection = needed.select().stream().map(Sql::mysql).collect(Collectors.joining(","));
            String inserted = needed.insert().stream().map(Sql::mysql).collect(Collectors.joining(","));
            try (var query = db.createStatement()) {
                query.setQueryTimeout(1);
                mysqlReadPlan(query, "SELECT " + selection + " FROM " + relation + " LIMIT 0");
                mysqlReadPlan(query, "EXPLAIN INSERT INTO " + relation + " (" + inserted + ") SELECT " + inserted
                        + " FROM " + relation + " WHERE 1=0");
                if (!needed.update().isEmpty()) {
                    String assignments = needed.update().stream().map(Sql::mysql)
                            .map(column -> column + "=" + column).collect(Collectors.joining(","));
                    mysqlReadPlan(query, "EXPLAIN UPDATE " + relation + " SET " + assignments + " WHERE 1=0");
                }
                if (receipt == null && mode != PipelineConfig.SyncMode.SNAPSHOT_ONLY)
                    mysqlReadPlan(query, "EXPLAIN DELETE FROM " + relation + " WHERE 1=0");
            }
            checks.add(new Check(target, object, action, State.OBSERVED, "OCEANBASE_DML_PLANS_OBSERVED", null));
        } catch (SQLException denied) {
            boolean grantDenied = denied.getErrorCode() == 1142;
            checks.add(new Check(target, object, action, grantDenied ? State.BLOCKED : State.UNCONFIRMED,
                    grantDenied ? "RELATION_GRANTS_MISSING" : "OCEANBASE_PLAN_UNCONFIRMED", remedy));
        }
    }

    private static Set<String> oceanBaseBaseColumns(Connection db, String database, String table) throws SQLException {
        var columns = new HashSet<String>();
        try (var query = db.prepareStatement(OCEANBASE_BASE_COLUMNS)) {
            query.setQueryTimeout(1);
            query.setString(1, database);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (database.equals(rows.getString(1)) && table.equals(rows.getString(2))) columns.add(rows.getString(3));
            }
        }
        return columns;
    }

    private static boolean mysqlInnoDbBaseTable(Connection db, TableRouting.Destination target) throws SQLException {
        try (var check = db.prepareStatement(MYSQL_INNODB_TABLE)) {
            check.setQueryTimeout(1);
            check.setString(1, target.namespace());
            check.setString(2, target.table());
            try (var relations = check.executeQuery()) { return relations.next(); }
        }
    }

    private void mysqlReadPlan(java.sql.Statement query, String statement) throws SQLException {
        if (System.nanoTime() - deadline >= 0) {
            truncated = true;
            throw new java.sql.SQLTimeoutException();
        }
        try (var ignored = query.executeQuery(statement)) { /* Consume no business rows. */ }
    }

    private void mysqlFailure(String target, String scope, String action, String remedy, SQLException denied) {
        boolean grantDenied = switch (denied.getErrorCode()) { case 1044, 1142, 1143, 1227 -> true; default -> false; };
        checks.add(new Check(target, scope, action, grantDenied ? State.BLOCKED : State.UNCONFIRMED,
                grantDenied ? "RELATION_GRANTS_MISSING" : "MYSQL_PLAN_UNCONFIRMED", remedy));
    }

    private static String mysqlName(String database, String table) { return Sql.mysql(database) + "." + Sql.mysql(table); }

    public void sqlServerSource(Connection db, List<SqlServerCaptureScope> tables, SqlServerCaptureScope fence) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        checks.add(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "SQLSERVER_CDC_NOT_READ", "VERIFY_SQLSERVER_CAPTURE_AND_RESUME"));
        sqlServerMaximumLsn(db);
        sqlServerCaptureColumns(db, "ddl_history", null, List.of("object_id", "ddl_lsn"));
        sqlServerCaptureColumns(db, fence.captureTable(), Integer.toString(fence.captureId()),
                List.of("__$start_lsn", "__$operation", "id"));
        sqlServerFenceInsert(db, fence);
        sqlServerMinimumLsn(db, fence);
        for (var capture : tables) {
            if (!available()) return;
            TableSchema table = capture.source();
            sqlServerTable(db, null, table.database, table.name, table.columns);
            var columns = new ArrayList<>(List.of("__$start_lsn", "__$command_id", "__$seqval", "__$operation"));
            for (var column : table.columns) columns.add(column.name);
            sqlServerCaptureColumns(db, capture.captureTable(), Integer.toString(capture.captureId()), columns);
            sqlServerMinimumLsn(db, capture);
        }
    }

    private void sqlServerMaximumLsn(Connection db) {
        if (!available()) return;
        inspect(db, null, null, "CDC_POSITION", SQLSERVER_MAXIMUM_LSN, row -> row.next() && row.getBoolean(1)
                ? new Check(null, null, "CDC_POSITION", State.OBSERVED, "SQLSERVER_CDC_MAXIMUM_LSN_OBSERVED", null)
                : new Check(null, null, "CDC_POSITION", State.UNCONFIRMED, "SQLSERVER_CDC_MAXIMUM_LSN_UNAVAILABLE",
                        "VERIFY_SQLSERVER_CAPTURE_AND_RESUME"));
    }

    private void sqlServerMinimumLsn(Connection db, SqlServerCaptureScope capture) {
        if (!available()) return;
        String object = "cdc." + capture.captureTable();
        inspect(db, null, object, "CDC_POSITION", SQLSERVER_MINIMUM_LSN, row -> {
            if (!row.next()) return catalogUnavailable(null, object, "CDC_POSITION");
            if (row.getBoolean(1)) return new Check(null, object, "CDC_POSITION", State.OBSERVED,
                    "SQLSERVER_CDC_MINIMUM_LSN_OBSERVED", null);
            if (row.getBoolean(2)) return new Check(null, object, "CDC_POSITION", State.BLOCKED,
                    "SQLSERVER_CDC_GATING_ROLE_MISSING", "REVIEW_SQLSERVER_CDC_GATING_ROLE");
            return new Check(null, object, "CDC_POSITION", State.UNCONFIRMED,
                    "SQLSERVER_CDC_MINIMUM_LSN_UNAVAILABLE", "VERIFY_SQLSERVER_CAPTURE_AND_RESUME");
        }, capture.captureInstance(), Integer.toString(capture.captureId()), Integer.toString(capture.sourceId()));
    }

    private void sqlServerCaptureColumns(Connection db, String table, String objectId, List<String> columns) {
        if (!available()) return;
        String object = "cdc." + table;
        inspect(db, null, object, "CDC", SQLSERVER_CAPTURE_COLUMNS, rows -> {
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

    private void sqlServerFenceInsert(Connection db, SqlServerCaptureScope fence) {
        if (!available()) return;
        TableSchema source = fence.source();
        String object = source.qualifiedName();
        inspect(db, null, object, "SOURCE_FENCE", SQLSERVER_FENCE_INSERT, row -> {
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

    public void oracleSource(Connection pdb, List<String> selected) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        checks.add(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "ORACLE_LOGMINER_NOT_READ", "VERIFY_ORACLE_LOGMINER_AND_RESUME"));
        for (String object : selected) {
            if (!available()) return;
            int separator = object.indexOf('.');
            oracleTable(pdb, null, object.substring(0, separator), object.substring(separator + 1), null);
        }
    }

    public void oracleDestination(Connection pdb, PipelineConfig.Target target, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        if (!available()) return;
        checks.add(new Check(target.id, null, "TARGET_DDL", State.NOT_ATTEMPTED, "ORACLE_CREATE_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        if (!available()) return;
        checks.add(new Check(target.id, target.metadataSchema, "RECEIPT_DML", State.NOT_ATTEMPTED,
                "ORACLE_RECEIPTS_NOT_ATTEMPTED", "REVIEW_TARGET_DML"));
        var routing = target.routing();
        for (var table : tables) {
            var destination = routing.resolve(table);
            if (destination == null) continue;
            if (!available()) return;
            oracleTable(pdb, target.id, destination.namespace(), destination.table(), table.columns);
        }
    }

    private void oracleTable(Connection pdb, String target, String schema, String table, List<TableSchema.Column> columns) {
        String name = schema + "." + table;
        String action = target == null ? "SOURCE_READ" : "TARGET_DML";
        try {
            String evidence = OracleFlowGrants.inspect(pdb, schema, table, columns);
            Check result = switch (evidence) {
                case "RELATION_GRANTS_OBSERVED" -> new Check(target, name, action, State.OBSERVED, evidence, null);
                case "RELATION_GRANTS_MISSING" -> new Check(target, name, action, State.BLOCKED, evidence,
                        target == null ? "REVIEW_ORACLE_SOURCE_FLASHBACK" : "REVIEW_TARGET_DML");
                case "ROW_SECURITY_ENABLED" -> new Check(target, name, action, State.UNCONFIRMED, evidence, "REVIEW_ROW_SECURITY");
                default -> new Check(target, name, action, State.UNCONFIRMED, evidence, "REVIEW_CATALOG");
            };
            checks.add(result);
        } catch (SQLException inaccessible) {
            checks.add(catalogUnavailable(target, name, action));
        }
    }

    public void sqlServerDestination(Connection db, PipelineConfig.Target target, List<TableSchema> tables) {
        deadline = System.nanoTime() + BUDGET_NANOS;
        var mode = target.effectiveSyncMode();
        sqlServerSchemaBootstrap(db, target.id, target.metadataSchema);
        sqlServerReceipt(db, target.id, target.metadataSchema, JOB_RECEIPT, mode);
        sqlServerReceipt(db, target.id, target.metadataSchema, TABLE_RECEIPT, mode);
        var routing = target.routing();
        Set<String> schemas = new LinkedHashSet<>();
        for (var table : tables) {
            var destination = routing.resolve(table);
            if (destination == null) continue;
            if (!available()) return;
            if (schemas.add(destination.namespace())) {
                sqlServerSchemaBootstrap(db, target.id, destination.namespace());
                sqlServerReceipt(db, target.id, destination.namespace(), OWNER_RECEIPT, mode);
            }
            if (!available()) return;
            sqlServerTable(db, target.id, destination.namespace(), destination.table(), table.columns);
        }
    }

    private void sqlServerSchemaBootstrap(Connection db, String target, String schema) {
        if (!available()) return;
        inspect(db, target, schema, "TARGET_DDL", SQLSERVER_SCHEMA_BOOTSTRAP, row -> {
            if (!row.next()) return catalogUnavailable(target, schema, "TARGET_DDL");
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
                return catalogUnavailable(target, schema, "TARGET_DDL");
            return new Check(target, schema, "TARGET_DDL", State.OBSERVED,
                    existing ? "SQLSERVER_SCHEMA_CREATE_TABLE_OBSERVED" : "SQLSERVER_SCHEMA_BOOTSTRAP_OBSERVED", null);
        }, schema);
    }

    private void sqlServerReceipt(Connection db, String target, String schema, ReceiptScope receipt, PipelineConfig.SyncMode mode) {
        if (!available()) return;
        String table = receipt == OWNER_RECEIPT ? TargetOwnership.CURRENT_TABLE : SqlServerTargetObjectMigration.name(receipt.suffix());
        String object = schema + "." + table;
        inspect(db, target, object, "RECEIPT_DML", SQLSERVER_COLUMN_GRANTS, rows -> {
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
            if (grants.contains(null)) return catalogUnavailable(target, object, "RECEIPT_DML");
            if (rowSecurity) return new Check(target, object, "RECEIPT_DML", State.UNCONFIRMED, "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
            return new Check(target, object, "RECEIPT_DML", State.OBSERVED, "SQLSERVER_RECEIPT_GRANTS_OBSERVED", null);
        }, schema, table);
    }

    private static ColumnAccess receiptAccess(ReceiptScope receipt, Set<String> columns, PipelineConfig.SyncMode mode,
                                              boolean includeRecoveryColumns) {
        var select = new ArrayList<>(receipt.select());
        var insert = new ArrayList<>(receipt.insert());
        var update = new HashSet<>(receipt.update());
        if (includeRecoveryColumns && receipt == JOB_RECEIPT && (columns.contains("skip_operation") || columns.contains("skip_hash"))) {
            select.addAll(List.of("skip_operation", "skip_hash"));
            update.addAll(List.of("skip_operation", "skip_hash"));
        }
        if (receipt == JOB_RECEIPT && mode == PipelineConfig.SyncMode.SNAPSHOT_ONLY) update.retainAll(Set.of("epoch"));
        if (receipt == TABLE_RECEIPT && mode == PipelineConfig.SyncMode.INCREMENTAL_ONLY) {
            select.remove("last_part_hash");
            insert.addAll(List.of("snapshot_id", "snapshot_state", "last_part_hash"));
            update.clear();
        }
        return new ColumnAccess(select, insert, update);
    }

    private static Integer sqlServerGrant(ResultSet row, int index) throws SQLException {
        int value = row.getInt(index);
        return row.wasNull() ? null : value;
    }

    private void sqlServerTable(Connection db, String target, String schema, String table, List<TableSchema.Column> columns) {
        String object = schema + "." + table;
        String action = target == null ? "SOURCE_READ" : "TARGET_DML";
        String remedy = target == null ? "REVIEW_SOURCE_SELECT" : "REVIEW_TARGET_DML";
        inspect(db, target, object, action, SQLSERVER_COLUMN_GRANTS, rows -> {
            var remaining = new HashSet<String>();
            for (var column : columns) remaining.add(column.name);
            boolean unknown = remaining.isEmpty();
            boolean rowSecurity = false;
            while (rows.next() && !remaining.isEmpty()) {
                if (!remaining.remove(rows.getString(1))) continue;
                int last = target == null ? 2 : 5;
                for (int i = 2; i <= last; i++) {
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

    private void schema(Connection db, String target, String schema, String query) {
        inspect(db, target, schema, "TARGET_DDL", query, row -> {
            if (!row.next()) return catalogUnavailable(target, schema, "TARGET_DDL");
            if (!row.getBoolean(1)) return row.getBoolean(4)
                    ? new Check(target, schema, "TARGET_DDL", State.OBSERVED, "DATABASE_CREATE_GRANTED", null)
                    : new Check(target, schema, "TARGET_DDL", State.BLOCKED, "DATABASE_CREATE_MISSING", "PROVISION_SCHEMA");
            return row.getBoolean(2) && row.getBoolean(3)
                    ? new Check(target, schema, "TARGET_DDL", State.OBSERVED, "SCHEMA_USAGE_CREATE_GRANTED", null)
                    : new Check(target, schema, "TARGET_DDL", State.BLOCKED, "SCHEMA_USAGE_CREATE_MISSING", "REVIEW_SCHEMA_GRANTS");
        }, schema);
    }

    private void table(Connection db, String target, String schema, String table, String action, String query) {
        String name = schema + "." + table;
        inspect(db, target, name, action, query,
                row -> relation(target, name, action, row, "REVIEW_TARGET_DML"), table, schema);
    }

    private static Check relation(String target, String name, String action, ResultSet row, String remedy) throws SQLException {
        if (!row.next() || !row.getBoolean(1)) return new Check(target, name, action, State.UNCONFIRMED,
                "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG");
        if (!row.getBoolean(2) || !row.getBoolean(3)) return new Check(target, name, action, State.BLOCKED,
                "RELATION_GRANTS_MISSING", remedy);
        if (row.getBoolean(4)) return new Check(target, name, action, State.UNCONFIRMED,
                "ROW_SECURITY_ENABLED", "REVIEW_ROW_SECURITY");
        return new Check(target, name, action, State.OBSERVED, "RELATION_GRANTS_OBSERVED", null);
    }

    private void inspect(Connection db, String target, String name, String action, String query, Outcome checked, String... values) {
        if (query == null) {
            checks.add(catalogUnavailable(target, name, action));
            return;
        }
        try (var plan = db.prepareStatement(query)) {
            plan.setQueryTimeout(1);
            for (int i = 0; i < values.length; i++) plan.setString(i + 1, values[i]);
            try (var row = plan.executeQuery()) { checks.add(checked.read(row)); }
        } catch (SQLException inaccessible) {
            checks.add(catalogUnavailable(target, name, action));
        }
    }

    private static Check catalogUnavailable(String target, String name, String action) {
        return new Check(target, name, action, State.UNCONFIRMED, "CATALOG_UNAVAILABLE", "REVIEW_CATALOG");
    }

    private boolean available() {
        if (checks.size() < MAX_CHECKS && System.nanoTime() - deadline < 0) return true;
        truncated = true;
        return false;
    }
}
