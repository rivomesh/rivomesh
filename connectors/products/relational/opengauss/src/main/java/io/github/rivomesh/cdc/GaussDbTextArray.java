package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetProvider.LegacyReceiptProfile.ColumnMapping;
import java.sql.Types;
import java.util.Set;

/** Preserve the complete native array literal, including dimensions and SQL null elements. */
public final class GaussDbTextArray {
    public static final String SOURCE_TYPE = io.github.rivomesh.GaussDbTableCatalog.TEXT_ARRAY;

    private static final ColumnMapping TARGET = new ColumnMapping("TEXT[]", Types.ARRAY,
            Set.of("_text", "text[]", "pg_catalog._text", "\"pg_catalog\".\"_text\""), Types.OTHER);

    private GaussDbTextArray() {}

    static ColumnMapping target(TableSchema.Column column) {
        return SOURCE_TYPE.equals(column.sourceType) ? TARGET : null;
    }
}
