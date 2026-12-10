package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetPairing;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashSet;
import java.util.Set;

public final class PostgresqlNativeTargetPairing implements JdbcTargetPairing {
    private static final String SCALAR_V2 = "postgresql-scalar-v2";
    private static final int MAX_VARCHAR_LENGTH = 10_485_760;

    @Override public String sourceProduct() { return "POSTGRESQL"; }
    @Override public Set<String> targetProducts() { return Set.of(sourceProduct()); }
    @Override public boolean supportsNativeTypes() { return true; }
    @Override public Set<String> nativeTypeProfiles() { return Set.of(SCALAR_V2); }

    @Override public NativeType nativeType(String profile, TableSchema table, TableSchema.Column column) {
        if (!SCALAR_V2.equals(profile) || column.sourceType == null) return null;
        return switch (column.sourceType) {
            case "1043" -> varchar(column);
            case "1700" -> numeric(table, column);
            default -> nativeType(table, column);
        };
    }

    private static NativeType varchar(TableSchema.Column column) {
        if (column.type != TableSchema.Type.STRING || column.length < 0 || column.length > MAX_VARCHAR_LENGTH)
            return null;
        return column.length == 0
                ? new NativeType("VARCHAR", Types.VARCHAR, "varchar")
                : new NativeType("VARCHAR(" + column.length + ")", Types.VARCHAR, "varchar", (int) column.length, null);
    }

    @Override public void checkNativeTypes(String profile, Connection connection, String namespace, String relation,
                                            TableSchema table) throws SQLException {
        if (!SCALAR_V2.equals(profile)) return;
        var unbounded = new HashSet<String>();
        for (var column : table.columns) {
            if ("1043".equals(column.sourceType) && column.type == TableSchema.Type.STRING && column.length == 0)
                unbounded.add(column.name);
        }
        if (unbounded.isEmpty()) return;

        // pgjdbc reports a configurable precision for columns with no length modifier.
        try (var query = connection.prepareStatement("""
                SELECT a.attname
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ? AND c.relname = ?
                  AND a.attnum > 0 AND NOT a.attisdropped
                  AND a.atttypid = 'pg_catalog.varchar'::pg_catalog.regtype AND a.atttypmod = -1
                """)) {
            query.setString(1, namespace);
            query.setString(2, relation);
            try (var columns = query.executeQuery()) {
                while (columns.next()) unbounded.remove(columns.getString(1));
            }
        }
        if (!unbounded.isEmpty())
            throw new IllegalStateException("TARGET_COLUMN_TYPE_MISMATCH",
                    new IllegalStateException("columns=" + unbounded.stream().sorted().toList() + ", expected=VARCHAR"));
    }

    private static NativeType numeric(TableSchema table, TableSchema.Column column) {
        if (column.type != TableSchema.Type.DECIMAL || column.precision < 1 || column.precision > 65
                || column.scale < 0 || column.scale > 30 || column.scale > column.precision) return null;
        // Only preserve declarations that match the precision and scale used by the row codec.
        int modifier = 4 + ((column.precision << 16) | column.scale);
        if (!Integer.toString(modifier).equals(table.properties.get("pg.modifier." + column.name))) return null;
        return new NativeType("NUMERIC(" + column.precision + "," + column.scale + ")", Types.NUMERIC, "numeric",
                column.precision, column.scale);
    }

    @Override public NativeType nativeType(TableSchema table, TableSchema.Column column) {
        if (column.type != TableSchema.Type.INT64 || column.sourceType == null) return null;
        return switch (column.sourceType) {
            case "21" -> new NativeType("SMALLINT", Types.SMALLINT, "int2");
            case "23" -> new NativeType("INTEGER", Types.INTEGER, "int4");
            default -> null;
        };
    }
}
