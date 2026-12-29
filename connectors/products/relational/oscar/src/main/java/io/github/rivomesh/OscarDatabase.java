package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;

/** Database binding shared by snapshot identity and target inspection. */
record OscarDatabase(String name, String identity) {
    static boolean matches(Connection connection) throws SQLException {
        return "OSCAR".equalsIgnoreCase(connection.getMetaData().getDatabaseProductName());
    }

    static OscarDatabase primary(Connection connection, String failure) throws SQLException {
        if (!matches(connection)) throw new IllegalStateException(failure);
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("""
                    SELECT name,dbid,created FROM v$database
                    WHERE name=current_database() AND database_role='PRIMARY' AND open_mode='READ WRITE'
                    """)) {
                if (!rows.next()) throw new IllegalStateException(failure);
                String name = rows.getString(1), id = rows.getString(2), created = rows.getString(3);
                if (name == null || id == null || created == null || rows.next())
                    throw new IllegalStateException(failure);
                return new OscarDatabase(name, id + "/" + created);
            }
        }
    }

}
