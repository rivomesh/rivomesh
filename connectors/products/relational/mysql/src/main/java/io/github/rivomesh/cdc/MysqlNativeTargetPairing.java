package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetPairing;

import java.sql.Types;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;

public final class MysqlNativeTargetPairing implements JdbcTargetPairing {
    private static final String PROFILE = "mysql-scalar-v1";

    @Override public String sourceProduct() { return "MYSQL"; }
    @Override public Set<String> targetProducts() { return Set.of(sourceProduct()); }
    @Override public Set<String> nativeTypeProfiles() { return Set.of(PROFILE); }

    @Override public NativeType nativeType(String profile, TableSchema table, TableSchema.Column column) {
        if (!PROFILE.equals(profile) || !"InnoDB".equals(table.sourceEngine) || column.sourceType == null)
            return null;
        String sourceType = table.properties.get("mysql.type." + column.name);
        if (sourceType == null) return null;
        return switch (column.type) {
            case INT64, UINT64 -> integer(column, sourceType);
            case DECIMAL -> decimal(column, sourceType);
            case BYTES -> binary(column, sourceType);
            default -> null;
        };
    }

    @Override public byte[] binaryParameter(String profile, TableSchema table, TableSchema.Column column, byte[] value) {
        if (value.length >= column.length) return value;
        var type = nativeType(profile, table, column);
        // MySQL binlog images can omit zero padding that BINARY key predicates require.
        return type != null && type.jdbcType() == Types.BINARY ? Arrays.copyOf(value, type.precision()) : value;
    }

    private static NativeType integer(TableSchema.Column column, String sourceType) {
        int jdbcType = switch (sourceType) {
            case "tinyint" -> Types.TINYINT;
            case "smallint" -> Types.SMALLINT;
            case "mediumint", "int" -> Types.INTEGER;
            case "bigint" -> Types.BIGINT;
            default -> Types.NULL;
        };
        if (jdbcType == Types.NULL) return null;
        String type = sourceType + (column.type == TableSchema.Type.UINT64 ? " unsigned" : "");
        // Display widths, including the special TINYINT(1) JDBC mapping, and ZEROFILL retain the default projection.
        if (!type.equals(column.sourceType)) return null;
        String declaration = type.toUpperCase(Locale.ROOT);
        return new NativeType(declaration, jdbcType, declaration);
    }

    private static NativeType decimal(TableSchema.Column column, String sourceType) {
        if (!"decimal".equals(sourceType) || column.precision < 1 || column.precision > 65
                || column.scale < 0 || column.scale > 30 || column.scale > column.precision)
            return null;
        String suffix = "(" + column.precision + "," + column.scale + ")";
        if (!("decimal" + suffix).equals(column.sourceType)) return null;
        return new NativeType("DECIMAL" + suffix, Types.DECIMAL, "DECIMAL", column.precision, column.scale);
    }

    private static NativeType binary(TableSchema.Column column, String sourceType) {
        if (column.length < 1) return null;
        int jdbcType = switch (sourceType) {
            case "binary" -> column.length <= 255 ? Types.BINARY : Types.NULL;
            case "varbinary" -> column.length <= 65535 ? Types.VARBINARY : Types.NULL;
            default -> Types.NULL;
        };
        if (jdbcType == Types.NULL || !(sourceType + "(" + column.length + ")").equals(column.sourceType))
            return null;
        String type = sourceType.toUpperCase(Locale.ROOT);
        return new NativeType(type + "(" + column.length + ")", jdbcType, type, (int) column.length, null);
    }
}
