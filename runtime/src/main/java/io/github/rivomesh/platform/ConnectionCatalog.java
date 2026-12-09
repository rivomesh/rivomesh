package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.AnalyticalTargets;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationDetail;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationSql;
import io.github.rivomesh.api.JdbcCatalogQuery;
import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Relation details for saved connections. Native names remain the identifiers used in requests. */
final class ConnectionCatalog {
    enum Format {
        NATIVE, PORTABLE;

        @com.fasterxml.jackson.annotation.JsonValue
        String wireName() {
            return this == NATIVE ? name() : io.github.rivomesh.LegacyJdbcOperations.name("portableRelationFormat", "PORTABLE");
        }

        @com.fasterxml.jackson.annotation.JsonCreator
        static Format fromWireName(String value) {
            for (var format : values()) if (format.wireName().equals(value)) return format;
            throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        }
    }

    record Column(String name, String nativeType, int position, boolean nullable, String comment,
                  String defaultExpression, String generatedExpression, String attributes, Projection projection) {}

    record Projection(String type, String status, String reason) {}

    record Relation(String catalog, String nativeSchema, String schema, String table, String type, Format format,
                    String comment, String viewDefinition, List<Column> columns,
                    Map<String, Object> constraintsAndIndexes, List<String> unavailable, boolean textTruncated,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                    Map<String, Object> nativeAttributes) {
        Relation(String catalog, String nativeSchema, String schema, String table, String type, Format format,
                 String comment, String viewDefinition, List<Column> columns, Map<String, Object> constraintsAndIndexes,
                 List<String> unavailable, boolean textTruncated) {
            this(catalog, nativeSchema, schema, table, type, format, comment, viewDefinition, columns,
                    constraintsAndIndexes, unavailable, textTruncated, Map.of());
        }
    }

    static final int ROW_LIMIT = AnalyticalCatalog.ROW_LIMIT;
    private static final int TEXT_LIMIT = AnalyticalCatalog.TextLimit.MAX_CHARACTERS;

    private ConnectionCatalog() {}

    private static RelationSql relationSql(String product) {
        var provider = JdbcWorkspaces.find(product);
        return provider == null ? null : provider.relationSql();
    }

    static boolean supports(String product) {
        var workspace = JdbcWorkspaces.find(product);
        return AnalyticalTargets.catalog(product) != null || workspace != null && workspace.relationReader() != null || relationSql(product) != null || JdbcRelationProviders.reader(product, false) != null || io.github.rivomesh.cdc.CatalogSnapshots.relationMetadata(product) || TargetProduct.hasCatalogWriter(product);
    }

    static Relation read(Connection connection, String product, String catalog, String schema,
                         String table, String kind, Format format, boolean standalone) throws SQLException {
        var nativeReader = JdbcRelationProviders.reader(product, standalone);
        if (nativeReader != null)
            return nativeRelation(nativeReader.read(connection, catalog, schema, table, kind,
                    format == Format.PORTABLE), format);
        var workspace = JdbcWorkspaces.find(product);
        if (workspace != null && workspace.relationReader() != null)
            return nativeRelation(workspace.relationReader().read(connection, catalog, schema, table, kind,
                    format == Format.PORTABLE), format);
        var target = JdbcTargets.external(product) ? TargetProduct.PROVIDED_JDBC : TargetProduct.fromName(product);
        var legacy = JdbcTargets.legacyWriter(target);
        var nativeSql = relationSql(product);
        if (nativeSql == null && legacy != null) nativeSql = legacy.relationSql();
        if (nativeSql == null) throw new IllegalArgumentException("CONNECTION_CATALOG_RELATION_UNAVAILABLE");
        String namespace = legacy != null && legacy.catalogNamespace() ? catalog : schema;
        var detail = new LinkedHashMap<>(DatabaseStructure.describeConnection(connection, target, product, catalog, schema, table));
        detail.remove("name");
        detail.remove("type");
        detail.remove("columns");
        var unavailable = new ArrayList<String>();
        if (detail.remove("unavailable") instanceof List<?> categories)
            categories.forEach(category -> unavailable.add(category.toString()));

        String definitionSql = nativeSql.definition();
        String comment = null, definition = null;
        try (var query = query(connection, definitionSql, namespace, table); var row = query.executeQuery()) {
            if (row.next()) {
                comment = row.getString(1);
                definition = row.getString(2);
            }
        }
        var bounded = new TextLimit();
        String textSql = nativeSql.separateViewDefinition(kind);
        if (kind.contains("VIEW") && textSql != null) {
            try (var statement = query(connection, textSql, namespace, table);
                 var rows = statement.executeQuery()) {
                if (rows.next()) definition = bounded.readLong(rows, 1);
            }
        }
        if (kind.contains("VIEW") && definition == null) unavailable.add("viewDefinition");

        String columnSql = nativeSql.columns();
        List<Column> columns = new ArrayList<>();
        try (var query = query(connection, columnSql, namespace, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                if (columns.size() == ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
                String name = rows.getString(1), nativeType = rows.getString(2);
                int position = rows.getInt(3);
                boolean nullable = "YES".equals(rows.getString(4));
                String columnComment = bounded.read(rows.getString(5));
                String attributes, defaultExpression, generatedExpression;
                if (nativeSql.streamedExpressions()) {
                    attributes = rows.getString(6);
                    String expression = bounded.readLong(rows, 7);
                    defaultExpression = "VIRTUAL".equals(attributes) ? null : expression;
                    generatedExpression = "VIRTUAL".equals(attributes) ? expression : null;
                } else {
                    defaultExpression = bounded.read(rows.getString(6));
                    generatedExpression = bounded.read(rows.getString(7));
                    attributes = bounded.read(rows.getString(8));
                }
                columns.add(new Column(name, bounded.read(nativeType), position, nullable, columnComment,
                        defaultExpression, generatedExpression, attributes,
                        format == Format.PORTABLE ? project(product, nativeType) : null));
            }
        }
        if (columns.isEmpty()) unavailable.add("columns");
        String projected = legacy != null && format == Format.PORTABLE ? legacy.projectedSchema(schema) : schema;
        return new Relation(catalog, schema, projected, table, kind,
                format, bounded.read(comment), bounded.read(definition), List.copyOf(columns), Map.copyOf(detail),
                List.copyOf(unavailable), bounded.truncated);
    }

    static Relation nativeRelation(RelationDetail detail, Format format) {
        var relation = detail.relation();
        var columns = relation.columns().stream().map(column -> {
            var p = column.projection();
            return new Column(column.name(), column.nativeType(), column.position(), column.nullable(),
                    column.comment(), column.defaultExpression(), column.generatedExpression(), column.attributes(),
                    p == null ? null : new Projection(p.type(), p.status(), p.reason()));
        }).toList();
        return new Relation(relation.catalog(), detail.nativeSchema(), detail.schema(), relation.table(), relation.type(),
                format, relation.comment(), relation.viewDefinition(), columns, relation.constraintsAndIndexes(),
                relation.unavailable(), relation.textTruncated(), detail.nativeAttributes());
    }

    static java.sql.PreparedStatement query(Connection connection, String sql, String namespace, String table)
            throws SQLException {
        return JdbcCatalogQuery.query(connection, sql, namespace, table);
    }

    static Projection project(String product, String type) {
        if (type == null || type.isBlank()) return new Projection(null, "UNMAPPED", "NATIVE_TYPE_UNAVAILABLE");
        if (JdbcWorkspaces.pgProtocol(product)) return new Projection(type, "NATIVE", null);
        var workspace = JdbcWorkspaces.find(product);
        var projection = workspace == null ? null : workspace.portableProjection(type);
        if (projection == null)
            projection = io.github.rivomesh.cdc.JdbcTargets.projectLegacyCatalogType(product, type);
        return projection == null ? new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING")
                : new Projection(projection.type(), projection.status(), projection.reason());
    }

    static final class TextLimit {
        private final AnalyticalCatalog.TextLimit limit = new AnalyticalCatalog.TextLimit();
        boolean truncated;
        String readLong(java.sql.ResultSet rows, int column) throws SQLException {
            try (var reader = rows.getCharacterStream(column)) {
                if (reader == null) return null;
                char[] characters = new char[TEXT_LIMIT + 1];
                int length = 0;
                while (length < characters.length) {
                    int received = reader.read(characters, length, characters.length - length);
                    if (received < 0) break;
                    length += received;
                }
                return read(new String(characters, 0, length));
            } catch (java.io.IOException failure) {
                throw new SQLException("Could not stream relation metadata", failure);
            }
        }
        String read(String value) {
            String result = limit.read(value);
            truncated = limit.truncated();
            return result;
        }
    }
}
