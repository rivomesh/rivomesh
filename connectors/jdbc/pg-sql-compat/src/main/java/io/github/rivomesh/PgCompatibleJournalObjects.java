package io.github.rivomesh;

import io.github.rivomesh.api.JournalStoreProvider.Constraint;
import io.github.rivomesh.api.JournalStoreProvider.ObjectCatalog;
import io.github.rivomesh.api.JournalStoreProvider.ObjectMigration;
import io.github.rivomesh.api.JournalStoreProvider.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** PostgreSQL-compatible catalog inventory and transactional object rename. */
public enum PgCompatibleJournalObjects implements ObjectMigration {
    INSTANCE;

    @Override public void prepare(Statement ddl, boolean configureLockTimeout) throws SQLException {
        // Compatible servers can reserve their lock timeout for administrators.
        if (configureLockTimeout) ddl.execute("SET LOCAL lock_timeout='5s'");
        ddl.execute("SET LOCAL statement_timeout='30s'");
    }

    @Override public boolean hasRelation(Connection db, String schema, String name) throws SQLException {
        try (var query = db.prepareStatement("SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n"
                + " ON n.oid=c.relnamespace WHERE n.nspname=? AND c.relname=?")) {
            query.setString(1, schema);
            query.setString(2, name);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    @Override
    public void lock(Connection db, Statement ddl, String schema, String prefix, String other,
                     Set<String> migratableTables, ObjectCatalog expected) throws SQLException {
        String tables = expected.tables().stream().map(table -> qualified(schema, table.name())).collect(Collectors.joining(", "));
        ddl.execute("LOCK TABLE " + tables + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        if (!expected.equals(inventory(db, schema, prefix, other, migratableTables)))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CATALOG_CHANGED");
    }

    @Override
    public void rename(Connection db, Statement ddl, String schema, String from, String to, ObjectCatalog catalog) throws SQLException {
        Map<Long,String> tableNames = new LinkedHashMap<>();
        catalog.tables().forEach(table -> tableNames.put(table.oid(), table.name()));
        for (Constraint constraint : catalog.constraints()) {
            String next = ObjectCatalog.rename(constraint.name(), from, to);
            if (!next.equals(constraint.name())) ddl.execute("ALTER TABLE " + qualified(schema, tableNames.get(constraint.table()))
                    + " RENAME CONSTRAINT " + PgIdentifier.quote(constraint.name()) + " TO " + PgIdentifier.quote(next));
        }
        // PostgreSQL renames the backing index with a constraint. Refresh before renaming independent indexes.
        for (Relation index : indexes(db, schema, tableNames.keySet())) {
            String next = ObjectCatalog.rename(index.name(), from, to);
            if (!next.equals(index.name())) ddl.execute("ALTER INDEX " + qualified(schema, index.name())
                    + " RENAME TO " + PgIdentifier.quote(next));
        }
        for (Relation table : catalog.tables()) ddl.execute("ALTER TABLE " + qualified(schema, table.name())
                + " RENAME TO " + PgIdentifier.quote(ObjectCatalog.rename(table.name(), from, to)));
    }

    @Override
    public ObjectCatalog inventory(Connection db, String schema, String prefix, String other,
                                   Set<String> migratableTables) throws SQLException {
        List<Relation> tables = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(2);
                    char kind = rows.getString(3).charAt(0);
                    if (name.startsWith(other) && migratableTables.contains(name.substring(other.length())))
                        throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION");
                    if (!name.startsWith(prefix) || kind == 'i') continue;
                    if (!migratableTables.contains(name.substring(prefix.length())) || kind != 'r' || !"p".equals(rows.getString(4)))
                        throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_UNSUPPORTED_OBJECT");
                    tables.add(new Relation(rows.getLong(1), name, kind));
                }
            }
        }
        if (tables.stream().noneMatch(table -> table.name().equals(prefix + "job")))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_LAYOUT_NOT_FOUND");
        Set<Long> tableIds = tables.stream().map(Relation::oid).collect(Collectors.toSet());
        List<Constraint> constraints = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.conrelid,c.conname FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.connamespace WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (tableIds.contains(rows.getLong(2)))
                    constraints.add(new Constraint(rows.getLong(1), rows.getLong(2), rows.getString(3)));
            }
        }
        List<Relation> indexes = indexes(db, schema, tableIds);
        if (indexes.stream().anyMatch(index -> index.name().startsWith(other))
                || constraints.stream().anyMatch(constraint -> constraint.name().startsWith(other)))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION");
        return new ObjectCatalog(tables, indexes, constraints);
    }

    private static List<Relation> indexes(Connection db, String schema, Set<Long> tables) throws SQLException {
        List<Relation> indexes = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,i.indrelid FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (tables.contains(rows.getLong(4)))
                    indexes.add(new Relation(rows.getLong(1), rows.getString(2), rows.getString(3).charAt(0)));
            }
        }
        return indexes;
    }

    private static String qualified(String schema, String name) {
        return PgIdentifier.quote(schema) + "." + PgIdentifier.quote(name);
    }
}
