package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetPairing;

import java.sql.Types;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;

public abstract class MysqlScalarPairing implements JdbcTargetPairing {
    private static final String EXTENDED="mysql-scalar-v2";
    private static final String PROFILE = "mysql-scalar-v1";
    protected boolean extended(String profile) { return EXTENDED.equals(profile); }


    @Override public Set<String> targetProducts() { return Set.of(sourceProduct()); }
    @Override public Set<String> nativeTypeProfiles() { return Set.of(PROFILE,EXTENDED); }

    @Override public NativeType nativeType(String profile, TableSchema table, TableSchema.Column column) {
        if (profile==null || !nativeTypeProfiles().contains(profile) || !"InnoDB".equals(table.sourceEngine) || column.sourceType == null)
            return null;
        String sourceType = table.properties.get("mysql.type." + column.name);
        if (sourceType == null) return null;
        if(extended(profile)){
            if(table.keyless())throw new IllegalArgumentException("MYSQL_NATIVE_IDENTITY_REQUIRED");
            if(sourceType.equals("bit")&&column.sourceType.matches("bit\\(([1-9]|[1-5][0-9]|6[0-3])\\)"))
                return new NativeType(column.sourceType,Types.BIT,"BIT");
            if(sourceType.equals("enum")||sourceType.equals("set")||sourceType.equals("varchar")){
                if(!column.sourceType.matches(sourceType+(sourceType.equals("varchar")?"\\([1-9][0-9]{0,4}\\)":"\\('[\\p{L}0-9 _-]+'(,'[\\p{L}0-9 _-]+')*\\)"))
                        ||!"utf8mb4".equals(column.charset)||column.collation==null||!column.collation.matches("utf8mb4_[a-z0-9_]+"))
                    throw new IllegalArgumentException("MYSQL_CHARACTER_PROFILE");
                return new NativeType(column.sourceType+" CHARACTER SET utf8mb4 COLLATE "+column.collation,
                    sourceType.equals("varchar")?Types.VARCHAR:Types.CHAR,sourceType.equals("varchar")?"varchar":"char");
            }
            if(sourceType.equals("datetime")&&column.sourceType.equals("datetime(6)"))
                return new NativeType("DATETIME(6)",Types.TIMESTAMP,"DATETIME");
        }
        return switch (column.type) {
            case INT64, UINT64 -> integer(column, sourceType);
            case DECIMAL -> decimal(column, sourceType);
            case BYTES -> binary(column, sourceType);
            default -> null;
        };
    }

    @Override public void checkNativeTypes(String profile,java.sql.Connection db,String schema,String name,TableSchema table)
            throws java.sql.SQLException{
        if(!extended(profile))return;
        try(var q=db.prepareStatement("SELECT COLUMN_NAME,COLUMN_TYPE,COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION")){
            q.setString(1,schema);q.setString(2,name);
            try(var rows=q.executeQuery()){
                for(var c:table.columns){
                    if(!rows.next()||!c.name.equals(rows.getString(1))||!c.sourceType.equals(rows.getString(2))
                            ||!java.util.Objects.equals(c.collation,rows.getString(3)))
                        throw new IllegalStateException("TARGET_COLUMN_TYPE_MISMATCH");
                }
            }
        }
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
