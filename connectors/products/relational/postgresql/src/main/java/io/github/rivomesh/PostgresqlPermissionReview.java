package io.github.rivomesh;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Native grant and logical slot observations for the roles exposed by the product. */
final class PostgresqlPermissionReview {
    private PostgresqlPermissionReview() {}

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
            "c.relrowsecurity");
    private static final String DESTINATION_SCHEMA = """
            SELECT n.oid IS NOT NULL, pg_catalog.has_schema_privilege(n.oid, 'USAGE'),
                   pg_catalog.has_schema_privilege(n.oid, 'CREATE'),
                   pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CREATE')
              FROM (VALUES (CAST(? AS text))) requested(name)
              LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = requested.name
            """;

    static void source(Connection db, List<TableSchema> tables, String publication, PostgresqlCapture.HistoricalSlot slot,
                       JdbcPermissionReview review) {
        review.record(new Check(null, null, "CDC", State.NOT_ATTEMPTED, "IDENTIFY_SYSTEM_OBSERVED", "VERIFY_SLOT_AND_RESUME"));
        if (!review.available()) return;
        review.record(new Check(null, publication, "CDC_PUBLICATION", State.OBSERVED, "POSTGRESQL_PUBLICATION_SCOPE_OBSERVED", null));
        if (review.available()) postgresHistoricalSlot(db, slot, review);
        for (var table : tables) {
            String name = table.database + "." + table.name;
            if (!review.available()) break;
            review.query(db, null, name, "SOURCE_READ", SOURCE_TABLE,
                    row -> relation(null, name, "SOURCE_READ", row, "REVIEW_SOURCE_SELECT"), table.name, table.database);
        }
    }

    private static void postgresHistoricalSlot(Connection db, PostgresqlCapture.HistoricalSlot slot, JdbcPermissionReview review) {
        if (slot == null) {
            review.record(postgresSlotCheck(null, State.UNCONFIRMED, "POSTGRESQL_RUNTIME_SLOT_NOT_BOUND"));
            return;
        }
        String name = slot.slot();
        if (!slot.matchingIdentity()) {
            review.record(postgresSlotCheck(name, State.BLOCKED, "POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED"));
            return;
        }
        String lsn = slot.lsn();
        review.query(db, null, name, "CDC_SLOT", POSTGRES_HISTORICAL_SLOT, row -> {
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

    static void destination(Connection db, JdbcPermissionReview.Destination target, JdbcPermissionReview review) {
        if (!review.available()) return;
        String id = target.target();
        schema(db, review, id, target.metadataSchema());
        for (String name : List.of("job", "table")) {
            if (!review.available()) return;
            table(db, review, id, target.metadataSchema(), PostgresqlTargetProtocol.receiptName(name), "RECEIPT_DML");
        }
        Set<String> namespaces = new LinkedHashSet<>();
        for (var destination : target.relations()) {
            if (!review.available()) return;
            if (namespaces.add(destination.namespace())) {
                schema(db, review, id, destination.namespace());
                if (!review.available()) return;
                table(db, review, id, destination.namespace(), target.ownershipTable(), "RECEIPT_DML");
                if (!review.available()) return;
            }
            table(db, review, id, destination.namespace(), destination.table(), "TARGET_DML");
        }
    }

    private static void schema(Connection db, JdbcPermissionReview review, String target, String schema) {
        review.query(db, target, schema, "TARGET_DDL", DESTINATION_SCHEMA,
                row -> JdbcPermissionReview.schemaOutcome(target, schema, row), schema);
    }

    private static void table(Connection db, JdbcPermissionReview review, String target, String schema,
                              String table, String action) {
        String name = schema + "." + table;
        review.query(db, target, name, action, POSTGRES_DESTINATION_TABLE,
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
}
