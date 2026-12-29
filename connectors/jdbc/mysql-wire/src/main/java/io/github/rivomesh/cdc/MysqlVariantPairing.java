package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.Set;

/** Same-product only. Reuse scalar codecs without inheriting MySQL's legacy profiles. */
public abstract class MysqlVariantPairing extends MysqlScalarPairing {
    private static final String PROFILE = "mysql-variant-v1";
    @Override protected boolean extended(String profile) { return PROFILE.equals(profile); }
    @Override public Set<String> nativeTypeProfiles() { return Set.of(PROFILE); }

    @Override public NativeType nativeType(String profile, TableSchema table, TableSchema.Column c) {
        if (!PROFILE.equals(profile)) return null;
        if (table.keyless() || c.sourceType == null || c.generationKind != null)
            throw new IllegalArgumentException("VARIANT_IDENTITY_OR_COLUMN");
        // Some servers preserve integer display widths in information_schema.
        if ("int".equals(table.properties.get("mysql.type."+c.name)) && c.type==TableSchema.Type.INT64
                && c.sourceType.equals("int(11)")) return new NativeType("INT(11)",Types.INTEGER,"INT");
        if ("bigint".equals(table.properties.get("mysql.type."+c.name)) && c.type==TableSchema.Type.UINT64
                && c.sourceType.equals("bigint(20) unsigned"))
            return new NativeType("BIGINT(20) UNSIGNED",Types.BIGINT,"BIGINT UNSIGNED");
        NativeType result=super.nativeType(profile,table,c);
        if (result==null) throw new IllegalArgumentException("VARIANT_COLUMN_UNSUPPORTED");
        return result;
    }

    @Override public void checkNativeTypes(String profile, Connection db, String schema, String name, TableSchema table)
            throws SQLException {
        if (!PROFILE.equals(profile)) return;
        checkConnection(db);
        super.checkNativeTypes(profile,db,schema,name,table);
    }
}
