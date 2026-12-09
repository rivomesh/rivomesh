package io.github.rivomesh;

import io.github.rivomesh.cdc.GaussDbCharacterType;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.SQLException;

/** Table catalog for GaussDB and openGauss using the shared PostgreSQL metadata reader. */
public final class GaussDbTableCatalog {
    public static final String TEXT_ARRAY = "GAUSSDB_TEXT_ARRAY";

    private GaussDbTableCatalog() {}

    static TableSchema describe(Connection connection,String schema,String name,String oid,String type,String id)
            throws SQLException {
        return describe(connection, schema, name, oid, type, id, false);
    }

    static TableSchema describe(Connection connection, String schema, String name, String oid, String type,
                                     String id, boolean gaussTextArray) throws SQLException {
        return describe(connection, schema, name, oid, type, id, gaussTextArray, false);
    }

    static TableSchema describe(Connection connection, String schema, String name, String oid, String type,
                                     String id, boolean gaussTextArray, boolean sqlAscii) throws SQLException {
        boolean gaussDb = "GAUSSDB".equals(type);
        return PgSnapshotCatalog.describe(connection, schema, name, oid, type, id, "d.adgencol", sqlAscii,
                (column, detail, modifier, metadata) -> {
                    String nativeOid = column.sourceType;
                    var character = gaussDb ? GaussDbCharacterType.read(metadata.getString(6), metadata.getString(7),
                            metadata.getString(8), metadata.getString(9)) : null;
                    if (gaussTextArray && "1009".equals(nativeOid)
                            && "pg_catalog".equals(metadata.getString(8)) && "b".equals(metadata.getString(9))) {
                        column.type = TableSchema.Type.STRING;
                        column.sourceType = TEXT_ARRAY;
                    } else if (gaussDb && "int1".equals(metadata.getString(7))
                            && "pg_catalog".equals(metadata.getString(8)) && "b".equals(metadata.getString(9))) {
                        column.type = TableSchema.Type.INT64;
                    } else if (character == null) {
                        if (gaussDb && "1043".equals(nativeOid))
                            throw new SourceColumnFailure("GAUSSDB_CHARACTER_LENGTH_UNSUPPORTED", detail, null);
                        try {
                            PostgresFamilySql.configureType(column, Integer.parseUnsignedInt(nativeOid), modifier);
                        } catch (IllegalStateException unsupported) {
                            String code = gaussDb && "POSTGRESQL_TYPE_UNSUPPORTED".equals(unsupported.getMessage())
                                    ? "GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED" : unsupported.getMessage();
                            throw new SourceColumnFailure(code, detail, unsupported);
                        }
                    } else {
                        column.type = TableSchema.Type.STRING;
                        column.length = character.length();
                        column.sourceType = character.sourceType();
                    }
                });
    }

}
