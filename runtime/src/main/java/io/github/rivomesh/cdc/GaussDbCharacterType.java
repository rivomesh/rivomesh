package io.github.rivomesh.cdc;

import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** GaussDB character declarations shared by the catalog projection and the snapshot writer. */
public record GaussDbCharacterType(int length, String sourceType, String reason) {
    private static final int POSTGRES_MAX_VARCHAR_LENGTH = 10_485_760;
    private static final Pattern VARIABLE = Pattern.compile(
            "(?:character varying|varchar2?|nvarchar2)(?:\\s*\\(([1-9][0-9]{0,7})(?:\\s+(char|byte))?\\))?");
    private static final String BYTE_LENGTH = "GAUSSDB_VARCHAR_BYTE_LENGTH";
    private static final String CHARACTER_LENGTH = "GAUSSDB_VARCHAR_CHARACTER_LENGTH";
    private static final String CLOB = "GAUSSDB_CLOB";

    public static GaussDbCharacterType read(String physical, String type, String namespace, String kind) {
        if (physical == null || !"pg_catalog".equals(namespace) || !"b".equals(kind)) return null;
        if ("clob".equals(type)) return new GaussDbCharacterType(0, CLOB, null);
        if (!Set.of("varchar", "varchar2", "nvarchar2").contains(type)) return null;
        var declaration = VARIABLE.matcher(physical.toLowerCase(Locale.ROOT));
        if (!declaration.matches()) return null;
        if (declaration.group(1) == null) return new GaussDbCharacterType(0, CHARACTER_LENGTH, null);
        int length = Integer.parseInt(declaration.group(1));
        if (length > POSTGRES_MAX_VARCHAR_LENGTH) return null;
        String unit = declaration.group(2);
        boolean characters = "char".equals(unit) || unit == null && "nvarchar2".equals(type);
        return new GaussDbCharacterType(length, characters ? CHARACTER_LENGTH : BYTE_LENGTH,
                characters ? null : "CHECK_GAUSSDB_BYTE_LENGTH");
    }

    public String postgresType() { return postgresType(length); }

    static String postgresType(TableSchema.Column column) {
        if (BYTE_LENGTH.equals(column.sourceType) || CHARACTER_LENGTH.equals(column.sourceType) || CLOB.equals(column.sourceType)) {
            if (column.length < 0 || column.length > POSTGRES_MAX_VARCHAR_LENGTH)
                throw new IllegalArgumentException("GAUSSDB_CHARACTER_LENGTH_UNSUPPORTED");
            return postgresType(column.length);
        }
        return null;
    }

    private static String postgresType(long length) { return length == 0 ? "TEXT" : "VARCHAR(" + length + ")"; }
}
