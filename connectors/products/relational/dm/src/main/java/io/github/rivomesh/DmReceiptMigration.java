package io.github.rivomesh;

import io.github.rivomesh.api.JdbcReceiptMigration;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

final class DmReceiptMigration implements JdbcReceiptMigration {
    static final DmReceiptMigration INSTANCE = new DmReceiptMigration();

    private DmReceiptMigration() {}

    @Override public long databaseIdentity(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT DB_MAGIC FROM V$RLOG")) {
                if (!rows.next()) throw migrationFailure("DATABASE_IDENTITY_UNAVAILABLE");
                long magic = rows.getLong(1);
                if (rows.wasNull() || magic == 0 || rows.next()) throw migrationFailure("DATABASE_IDENTITY_UNAVAILABLE");
                return magic;
            }
        }
    }

    @Override public long qualifiedDatabaseIdentity(Connection connection) throws SQLException {
        var profile = DmConnectionProfile.check(connection);
        if (!"NORMAL".equals(profile.get("role"))) throw migrationFailure("STANDALONE_DATABASE_REQUIRED");
        if (!"8.1.4.80".equals(profile.get("version"))) throw migrationFailure("NATIVE_VERSION_UNQUALIFIED");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT DSC_NODES FROM V$DATABASE")) {
                if (!rows.next() || rows.getInt(1) > 1 || rows.wasNull() || rows.next())
                    throw migrationFailure("STANDALONE_DATABASE_REQUIRED");
            }
        }
        return databaseIdentity(connection);
    }

    @Override public String ddlAutoCommit(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("SELECT PARA_VALUE FROM V$DM_INI WHERE PARA_NAME='DDL_AUTO_COMMIT'")) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw reviewFailure("DDL_MODE_UNAVAILABLE");
                String value = rows.getString(1);
                if (!"0".equals(value) && !"1".equals(value)) throw reviewFailure("DDL_MODE_UNAVAILABLE");
                return value;
            }
        }
    }

    @Override public Map<String, ObjectIdentity> catalog(Connection connection, String schema, List<String> names) throws SQLException {
        String markers = String.join(",", Collections.nCopies(names.size(), "?"));
        var objects = new TreeMap<String, ObjectIdentity>();
        try (var query = connection.prepareStatement("SELECT OBJECT_NAME,OBJECT_ID,OBJECT_TYPE FROM DBA_OBJECTS "
                + "WHERE OWNER=? AND OBJECT_NAME IN (" + markers + ")")) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            for (int index = 0; index < names.size(); index++) query.setString(index + 2, names.get(index));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (objects.putIfAbsent(name, new ObjectIdentity(name, rows.getLong(2), rows.getString(3))) != null)
                        throw reviewFailure("OBJECT_INVALID");
                }
            }
        }
        return objects;
    }

    @Override public void requireNoDependencies(Connection connection, String schema, String name) throws SQLException {
        for (String sql : List.of(
                "SELECT 1 FROM DBA_DEPENDENCIES WHERE REFERENCED_OWNER=? AND REFERENCED_NAME=?",
                "SELECT 1 FROM DBA_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?",
                "SELECT 1 FROM DBA_SYNONYMS WHERE TABLE_OWNER=? AND TABLE_NAME=?",
                "SELECT 1 FROM DBA_CONSTRAINTS child JOIN DBA_CONSTRAINTS parent "
                        + "ON child.R_OWNER=parent.OWNER AND child.R_CONSTRAINT_NAME=parent.CONSTRAINT_NAME "
                        + "WHERE parent.OWNER=? AND parent.TABLE_NAME=? AND child.CONSTRAINT_TYPE='R'")) {
            try (var query = connection.prepareStatement(sql)) {
                query.setQueryTimeout(5);
                query.setMaxRows(1);
                query.setString(1, schema);
                query.setString(2, name);
                try (var rows = query.executeQuery()) {
                    if (rows.next()) throw reviewFailure("DEPENDENT_OBJECT");
                }
            }
        }
    }

    @Override public void rename(Connection connection, String schema, String previous, String current) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            query.execute("ALTER TABLE " + PgIdentifier.quote(schema) + "." + PgIdentifier.quote(previous) + " RENAME TO " + PgIdentifier.quote(current));
        }
    }

    @Override public void createIntent(Connection connection, String schema, String table, String encoded) throws SQLException {
        if (encoded.length() > 4096 || !encoded.matches("[A-Za-z0-9+/]+={0,2}")) throw migrationFailure("CERTIFICATE_INVALID");
        // CTAS publishes the immutable intent row with the relation in one native DDL.
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            query.execute("CREATE TABLE " + PgIdentifier.quote(schema) + "." + PgIdentifier.quote(table)
                    + " AS SELECT CAST('PENDING' AS VARCHAR(8)) AS migration_phase, CAST('" + encoded
                    + "' AS VARCHAR(4096)) AS sealed_plan FROM DUAL");
        }
    }

    private static IllegalStateException migrationFailure(String reason) {
        return new IllegalStateException("DM_TARGET_MIGRATION_" + reason);
    }

    private static IllegalStateException reviewFailure(String reason) {
        return new IllegalStateException("DM_TARGET_REVIEW_" + reason);
    }
}
