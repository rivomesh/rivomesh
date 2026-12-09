package io.github.rivomesh;

import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.TreeMap;

/** Reads the PostgreSQL wire-type and primary key shape for a verified relation OID. */
final class PgSnapshotCatalog {
    @FunctionalInterface
    interface ColumnType {
        void configure(TableSchema.Column column, SourceColumnFailure.Detail detail, int modifier,
                       ResultSet metadata) throws SQLException;
    }

    private PgSnapshotCatalog() {}

    static void configureStandardType(TableSchema.Column column, SourceColumnFailure.Detail detail, int modifier,
                                      ResultSet metadata) {
        try {
            PostgresFamilySql.configureType(column, Integer.parseUnsignedInt(column.sourceType), modifier);
        } catch (IllegalStateException unsupported) {
            throw new SourceColumnFailure(unsupported.getMessage(), detail, unsupported);
        }
    }

    static TableSchema describe(Connection connection, String schema, String name, String oid, String type, String id,
                                String generationExpression, boolean sqlAscii, ColumnType columnType)
            throws SQLException {
        var table = new TableSchema();
        table.sourceEngine = type;
        table.database = schema;
        table.name = name;
        table.id = id;
        try (var query = connection.prepareStatement("""
                SELECT %s,a.atttypid::text,a.atttypmod,a.attnotnull,%s,
                       pg_catalog.format_type(a.atttypid,a.atttypmod),t.typname,n.nspname,t.typtype
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
                JOIN pg_catalog.pg_namespace n ON n.oid=t.typnamespace
                LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=?::oid AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum
                """.formatted(sqlAscii ? PostgresFamilySql.validateSqlAsciiUtf8("a.attname::text") : "a.attname",
                        generationExpression))) {
            query.setString(1, oid);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String generated = rows.getString(5);
                    var column = new TableSchema.Column();
                    column.name = rows.getString(1);
                    column.sourceType = rows.getString(2);
                    column.nullable = !rows.getBoolean(4);
                    int modifier = rows.getInt(3);
                    String nativeOid = column.sourceType;
                    var detail = new SourceColumnFailure.Detail(schema, name, column.name, rows.getString(6),
                            nativeOid, modifier, null);
                    if (generated != null && !generated.isEmpty())
                        throw new SourceColumnFailure(type + "_SOURCE_GENERATED_COLUMN_REQUIRES_PLAN", detail, null);
                    columnType.configure(column, detail, modifier, rows);
                    table.columns.add(column);
                    table.properties.put("pg.oid." + column.name, nativeOid);
                    table.properties.put("pg.modifier." + column.name, Integer.toString(modifier));
                }
            }
        }
        var key = new TreeMap<Integer, String>();
        try (var rows = connection.getMetaData().getPrimaryKeys(null, schema, name)) {
            while (rows.next()) key.put(rows.getInt("KEY_SEQ"), rows.getString("COLUMN_NAME"));
        }
        table.primaryKey.addAll(key.values());
        table.validate();
        return table;
    }
}
