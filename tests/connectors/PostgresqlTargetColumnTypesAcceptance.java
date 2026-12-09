package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class PostgresqlTargetColumnTypesAcceptance {
    public static void main(String[] args) throws Exception {
        var settings = new JdbcSink.Settings();
        settings.id = "postgres-target";
        settings.pipelineId = "native-column-fixture";
        settings.generation = "stable-generation";
        settings.fingerprint = Codec.sha256("native-column-fixture");
        settings.product = TargetProduct.fromName("POSTGRESQL");
        settings.driver = "org.postgresql.Driver";
        settings.url = args[0];
        settings.username = args[1];
        settings.password = System.getenv("RM_TEST_DATABASE_PASSWORD");
        settings.metadataSchema = "fixture_receipts";
        settings.databases.put("sales", "fixture_target");

        var table = new TableSchema();
        table.database = "sales";
        table.name = "orders";
        table.id = TableSchema.identity(table.database, "", table.name);
        table.primaryKey.add("id");
        var id = column("id", TableSchema.Type.INT64, null);
        id.nullable = false;
        var varchar = column("long_name", TableSchema.Type.STRING, "GAUSSDB_VARCHAR_CHARACTER_LENGTH");
        varchar.length = 5000;
        var decimal = column("amount", TableSchema.Type.DECIMAL, null);
        decimal.precision = 38;
        decimal.scale = 12;
        table.columns.addAll(List.of(id, column("tags", TableSchema.Type.STRING, "GAUSSDB_TEXT_ARRAY"),
                varchar, column("day", TableSchema.Type.DATE, "1082"),
                column("civil", TableSchema.Type.DATETIME, "1114"),
                column("instant", TableSchema.Type.TIMESTAMP, "1184"),
                column("clock", TableSchema.Type.TIME, "1083"), column("duration", TableSchema.Type.TIME, null),
                column("bytes", TableSchema.Type.BYTES, null), column("payload", TableSchema.Type.JSON, null), decimal));

        var first = row("24:00:00.000000", "2024-03-10 02:30:00.123456");
        var second = row("12:34:56.123456", "2024-11-03 01:30:00.654321");
        var insert = transaction(settings, table, 1, null, first);
        var update = transaction(settings, table, 2, first, second);
        SinkAdapter.Checkpoint original;
        try (var sink = new JdbcSink(settings)) {
            sink.activate(1);
            sink.prepare(1, table);
            var snapshot = new Journal.SnapshotState();
            snapshot.tableId = table.id;
            snapshot.schemaVersion = table.version;
            snapshot.snapshotId = "native-columns-empty";
            snapshot.state = "COMPLETE";
            sink.beginSnapshot(1, table, snapshot);
            sink.finishSnapshot(1, table, snapshot);
            sink.apply(1, 1, insert);
            sink.apply(1, 1, insert);
            original = sink.checkpoint();
            check(original.sequence == 1, "Duplicate insert advanced the checkpoint");
            checkRows(settings, sink, table, first);
        }
        try (var sink = JdbcSink.existing(settings)) {
            var resumed = sink.activate(2);
            check(original.transactionHash.equals(resumed.transactionHash), "Old receipt hash changed");
            sink.prepare(2, table);
            sink.apply(2, 1, insert);
            sink.apply(2, 2, update);
            sink.apply(2, 2, update);
            check(sink.checkpoint().sequence == 2, "Replay failed to advance exactly once");
            checkRows(settings, sink, table, second);
        }
        System.out.println("POSTGRESQL_TARGET_COLUMN_TYPES_REPLAYED 1 -> 2");
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, String sourceType) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = sourceType;
        return column;
    }

    private static List<Cell> row(String clock, String civil) {
        return List.of("1", "{\"two words\",NULL,\"literal NULL\"}", "字".repeat(4999), "2024-03-10",
                civil, "2024-11-03 05:30:00.123456", clock, "-36:11:01.123456", "AP8=",
                "{\"n\":18446744073709551615,\"p\":1234567890.1234567890123}", "99999999999999999999999999.123456789012")
                .stream().map(Cell::value).toList();
    }

    private static SourceTransaction transaction(JdbcSink.Settings settings, TableSchema table, long sequence,
                                                 List<Cell> before, List<Cell> after) {
        var event = new Change();
        event.eventId = "native-column-event-" + sequence;
        event.tableId = table.id;
        event.operation = before == null ? Change.Operation.INSERT : Change.Operation.UPDATE;
        event.before = before;
        event.after = after;
        var transaction = new SourceTransaction();
        transaction.id = "native-column-transaction-" + sequence;
        transaction.streamGeneration = settings.generation;
        transaction.position = new SourcePosition(1, "MYSQL", "native-column-source",
                Map.of("gtidSet", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-" + sequence));
        transaction.changes.add(event);
        return transaction;
    }

    private static void checkRows(JdbcSink.Settings settings, JdbcSink sink, TableSchema table, List<Cell> expected)
            throws Exception {
        String canonical = RowValues.canonical(table, expected);
        try (var reader = sink.validationRead(table, sink.checkpoint(), 10000, 65536)) {
            var rows = reader.next(2);
            check(rows.size() == 1 && canonical.equals(RowValues.canonical(table, rows.getFirst().values)),
                    "Checkpoint validation lost source values");
        }
        var relation = new Relation(settings.databases.get("sales"), table.name);
        try (Connection connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password)) {
            var nativeRoutes = JdbcTargets.maintenance(settings.product, null).crossDatabaseRoutes();
            try (var prepared = nativeRoutes.scan(connection, relation, table, 2); var rows = prepared.executeQuery()) {
                check(rows.next(), "Cross-database comparison did not return the row");
                var decoded = JdbcTargetRead.readRow(rows, table, settings.product, 65536, () -> {});
                check(canonical.equals(RowValues.canonical(table, decoded.values)), "Cross-database comparison lost source values");
                check(!rows.next(), "Cross-database comparison returned duplicate rows");
            }
            try (var sql = connection.prepareStatement("""
                    SELECT pg_catalog.format_type(a.atttypid,a.atttypmod)
                    FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
                      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=? AND c.relname=? AND a.attnum>0 AND NOT a.attisdropped
                    ORDER BY a.attnum
                    """)) {
                sql.setString(1, relation.schema());
                sql.setString(2, relation.name());
                var actual = new ArrayList<String>();
                try (var rows = sql.executeQuery()) {
                    while (rows.next()) actual.add(rows.getString(1));
                }
                check(actual.equals(List.of("bigint", "text[]", "character varying(5000)", "date",
                        "timestamp(6) without time zone", "timestamp(6) without time zone", "time(6) without time zone",
                        "interval", "bytea", "jsonb", "numeric(38,12)")), "Native declarations changed: " + actual);
            }
        }
    }

    private static void check(boolean condition, String failure) {
        if (!condition) throw new AssertionError(failure);
    }
}
