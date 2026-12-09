package io.github.rivomesh.cdc;

import io.github.rivomesh.api.EmbeddedStorage.Catalog;
import io.github.rivomesh.api.EmbeddedStorage.JournalTable;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Names and catalog verification for the local H2 journal. */
final class H2JournalObjects {
    static final String PREFIX = JournalObjectNames.CURRENT_PREFIX;
    static final String LEGACY_PREFIX = JournalObjectNames.LEGACY_PREFIX;

    private H2JournalObjects() {}

    static boolean hasLegacyLayout(Connection connection, String schema) throws SQLException {
        var tables = tables(connection, schema);
        if (tables.contains(PREFIX + "job") && tables.contains(LEGACY_PREFIX + "job")) throw Catalog.collision();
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
            for (var item : original.constraints().entrySet()) {
                String name = item.getKey(), destination = Catalog.currentName(name);
                if (!name.equals(destination))
                    ddl.execute("ALTER TABLE " + qualified(schema, item.getValue()) + " RENAME CONSTRAINT "
                            + quote(name) + " TO " + quote(destination));
            }
            for (String name : indexes(connection, schema).keySet()) {
                String destination = Catalog.currentName(name);
                if (!name.equals(destination))
                    ddl.execute("ALTER INDEX " + qualified(schema, name) + " RENAME TO " + quote(destination));
            }
            for (String name : original.tables()) {
                String destination = Catalog.currentName(name);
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

    static JournalTable findJournal(Connection connection, String pipelineId) throws SQLException {
        JournalTable found = null;
        try (var query = connection.prepareStatement("""
                SELECT TABLE_SCHEMA,TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_NAME IN (?,?) AND TABLE_TYPE='BASE TABLE'
                """)) {
            query.setString(1, PREFIX + "job");
            query.setString(2, LEGACY_PREFIX + "job");
            try (var tables = query.executeQuery()) {
                while (tables.next()) {
                    String namespace = tables.getString(1), table = tables.getString(2);
                    try (var pipeline = connection.prepareStatement("SELECT 1 FROM "
                            + qualified(namespace, table) + " WHERE pipeline_id=?")) {
                        pipeline.setString(1, pipelineId);
                        try (var exists = pipeline.executeQuery()) {
                            if (exists.next()) {
                                if (found != null) throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_LAYOUT_AMBIGUOUS");
                                found = new JournalTable(namespace, table);
                            }
                        }
                    }
                }
            }
        }
        return found;
    }
}
