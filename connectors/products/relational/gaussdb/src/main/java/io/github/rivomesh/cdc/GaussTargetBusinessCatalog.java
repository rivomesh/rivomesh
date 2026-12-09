package io.github.rivomesh.cdc;

import io.github.rivomesh.PgCompatibleJournalDialect;
import io.github.rivomesh.PostgresRelationCatalog;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcTargetProvider.LegacyBusinessCatalog;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Native business relations used by the historical Gauss JDBC target profiles. */
public final class GaussTargetBusinessCatalog implements LegacyBusinessCatalog {
    @Override public Set<String> products() { return Set.of("GAUSS", "GAUSSDB", "OPENGAUSS"); }

    @Override public boolean matchesDatabaseProduct(String name) {
        return name.contains("gauss") || PostgresRelationCatalog.matchesDatabaseProduct(name);
    }

    @Override public boolean namespaceExists(Connection connection, String namespace) throws SQLException {
        return PgCompatibleJournalDialect.INSTANCE.namespaceExists(connection, namespace);
    }

    @Override public String stringDeclaration(TableSchema.Column column) {
        return column.length > 0 && column.length <= 4000
                ? "VARCHAR(" + Math.multiplyExact(column.length, 4) + ")" : null;
    }

    @Override public Boolean matchesColumn(TableSchema.Column column, int jdbcType, String typeName) {
        return switch (column.type) {
            case JSON -> typeName.equals("jsonb") || jdbcType == Types.OTHER && typeName.equals("\"pg_catalog\".\"jsonb\"");
            case DATE -> jdbcType == Types.DATE || jdbcType == Types.TIMESTAMP;
            default -> null;
        };
    }

    @Override public void requireNoImportedKeys(Connection connection, String namespace, String table) throws SQLException {
        PostgresRelationCatalog.requireNoImportedKeys(connection, namespace, table);
    }

    @Override public Map<String, JdbcSqlTarget.Index> indexes(Connection connection, String namespace, String table)
            throws SQLException {
        var indexes = new HashMap<String, JdbcSqlTarget.Index>();
        GaussIndexCatalog.read(connection, namespace, table).forEach((name, index) ->
                indexes.put(name, new JdbcSqlTarget.Index(index.columns(), index.unique(), index.plain())));
        return indexes;
    }
}
