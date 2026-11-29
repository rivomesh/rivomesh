package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Names and catalog verification for the local H2 journal. */
final class H2JournalObjects {
    static final String PREFIX = JdbcJournal.OBJECT_PREFIX;
    static final String LEGACY_PREFIX = JdbcJournal.LEGACY_OBJECT_PREFIX;

    private H2JournalObjects() {}

    record Catalog(Set<String> tables, Map<String,String> constraints, Map<String,String> indexes) {
        Catalog renamed() {
            var renamedTables = new TreeSet<String>();
            for (String table : tables) {
                if (!renamedTables.add(neutral(table))) throw collision();
            }
            return new Catalog(renamedTables, renamedBindings(constraints), renamedBindings(indexes));
        }

        private static Map<String,String> renamedBindings(Map<String,String> objects) {
            var result = new TreeMap<String,String>();
            objects.forEach((name, table) -> {
                if (result.putIfAbsent(neutral(name), neutral(table)) != null) throw collision();
            });
            return result;
        }
    }

    static boolean hasLegacyLayout(Connection connection, String schema) throws SQLException {
        var tables = tables(connection, schema);
        if (tables.contains(PREFIX + "job") && tables.contains(LEGACY_PREFIX + "job")) throw collision();
        return tables.contains(LEGACY_PREFIX + "job");
    }

    static Catalog catalog(Connection connection, String schema) throws SQLException {
        return new Catalog(tables(connection, schema), namedObjects(connection, schema,
                "SELECT CONSTRAINT_NAME,TABLE_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=?"),
                indexes(connection, schema));
    }

    static void rename(Connection connection, String schema, Catalog original) throws SQLException {
        // Detect collisions before any DDL. H2 commits DDL separately, so run it on the private copy.
        original.renamed();
        try (var ddl = connection.createStatement()) {
            for (var item : original.constraints.entrySet()) {
                String name = item.getKey(), destination = neutral(name);
                if (!name.equals(destination))
                    ddl.execute("ALTER TABLE " + qualified(schema, item.getValue()) + " RENAME CONSTRAINT "
                            + quote(name) + " TO " + quote(destination));
            }
            for (String name : indexes(connection, schema).keySet()) {
                String destination = neutral(name);
                if (!name.equals(destination))
                    ddl.execute("ALTER INDEX " + qualified(schema, name) + " RENAME TO " + quote(destination));
            }
            for (String name : original.tables) {
                String destination = neutral(name);
                if (!name.equals(destination))
                    ddl.execute("ALTER TABLE " + qualified(schema, name) + " RENAME TO " + quote(destination));
            }
        }
    }

    static String qualified(String schema, String name) {
        return quote(schema) + "." + quote(name);
    }

    static String quote(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    private static Set<String> tables(Connection connection, String schema) throws SQLException {
        var tables = new TreeSet<String>();
        try (var query = connection.prepareStatement("""
                SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE'
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) tables.add(rows.getString(1));
            }
        }
        return tables;
    }

    private static Map<String,String> indexes(Connection connection, String schema) throws SQLException {
        return namedObjects(connection, schema,
                "SELECT INDEX_NAME,TABLE_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_SCHEMA=?");
    }

    private static Map<String,String> namedObjects(Connection connection, String schema, String sql) throws SQLException {
        var objects = new TreeMap<String,String>();
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) objects.put(rows.getString(1), rows.getString(2));
            }
        }
        return objects;
    }

    private static String neutral(String name) {
        if (name.startsWith(LEGACY_PREFIX)) return PREFIX + name.substring(LEGACY_PREFIX.length());
        if (name.startsWith("RM3_")) return "RM_" + name.substring(LEGACY_PREFIX.length());
        return name;
    }

    private static IllegalStateException collision() {
        return new IllegalStateException("LOCAL_JOURNAL_MIGRATION_OBJECT_NAME_COLLISION");
    }
}
