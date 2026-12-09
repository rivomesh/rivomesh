package io.github.rivomesh.platform;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.JdbcCatalogQuery;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationDetail;
import io.github.rivomesh.cdc.GaussDbCharacterType;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** openGauss has a different catalog for generated columns and Oracle-compatible storage types. */
final class OpenGaussCatalog {
    private static final String SELECTED = """
            WITH selected AS (
                SELECT c.oid,c.relkind,c.relowner,
                       pg_catalog.has_table_privilege(c.oid,'SELECT') AS full_read
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid=c.relnamespace
                WHERE CAST(s.nspname AS text) COLLATE "C"=? AND CAST(c.relname AS text) COLLATE "C"=?
                  AND c.relkind IN ('r','v','m','f','p')
                  AND pg_catalog.has_schema_privilege(s.oid,'USAGE')
                  AND (pg_catalog.has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                       OR pg_catalog.has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER'))
            )
            """;
    private static final String HEADER = SELECTED + """
            SELECT full_read,
                   CASE WHEN full_read THEN pg_catalog.obj_description(oid,'pg_class') END,
                   CASE WHEN relkind IN ('v','m') AND pg_catalog.pg_has_role(relowner,'USAGE')
                        THEN pg_catalog.pg_get_viewdef(oid,true) END,
                   EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                           WHERE attrelid='pg_catalog.pg_attrdef'::regclass
                             AND attname='adgencol' AND NOT attisdropped),
                   EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                           WHERE attrelid='pg_catalog.pg_attribute'::regclass
                             AND attname='attgenerated' AND NOT attisdropped),
                   EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                           WHERE attrelid='pg_catalog.pg_attribute'::regclass
                             AND attname='attidentity' AND NOT attisdropped)
            FROM selected
            """;
    private static final String COLUMNS = SELECTED + """
            SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnum,
                   a.attnotnull OR t.typnotnull,pg_catalog.col_description(r.oid,a.attnum),
                   CASE WHEN r.full_read THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,
                   %s,t.typname,tn.nspname,t.typtype,%s
            FROM selected r JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid
            JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
            JOIN pg_catalog.pg_namespace tn ON tn.oid=t.typnamespace
            LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum
            WHERE a.attnum>0 AND NOT a.attisdropped
              AND pg_catalog.has_column_privilege(r.oid,a.attnum,'SELECT,INSERT,UPDATE,REFERENCES')
            ORDER BY a.attnum
            """;
    private static final String KEYS = SELECTED + """
            SELECT q.contype,q.conname,a.attname,member.position,ns.nspname,t.relname,p.attname
            FROM selected r JOIN pg_catalog.pg_constraint q ON q.conrelid=r.oid
            CROSS JOIN pg_catalog.generate_series(1,256) member(position)
            JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid AND a.attnum=q.conkey[member.position]
            LEFT JOIN pg_catalog.pg_class t ON t.oid=q.confrelid
                AND pg_catalog.has_schema_privilege(t.relnamespace,'USAGE')
                AND pg_catalog.has_table_privilege(t.oid,'SELECT')
            LEFT JOIN pg_catalog.pg_namespace ns ON ns.oid=t.relnamespace
            LEFT JOIN pg_catalog.pg_attribute p ON p.attrelid=t.oid AND p.attnum=q.confkey[member.position]
            WHERE r.full_read AND q.contype IN ('p','f') AND member.position<=pg_catalog.array_length(q.conkey,1)
            ORDER BY q.contype,q.conname,member.position
            """;
    private static final String CONSTRAINTS = SELECTED + """
            SELECT q.conname,CASE q.contype WHEN 'u' THEN 'UNIQUE' ELSE 'CHECK' END,
                   pg_catalog.pg_get_constraintdef(q.oid,true)
            FROM selected r JOIN pg_catalog.pg_constraint q ON q.conrelid=r.oid
            WHERE r.full_read AND q.contype IN ('u','c')
            ORDER BY q.conname
            """;
    private static final String INDEXES = SELECTED + """
            SELECT c.relname,a.attname,member.position,am.amname,i.indisunique,i.indisprimary,
                   i.indisvalid AND i.indisready,
                   CASE WHEN i.indkey[member.position-1]=0
                        THEN pg_catalog.pg_get_indexdef(i.indexrelid,member.position,true) END
            FROM selected r JOIN pg_catalog.pg_index i ON i.indrelid=r.oid
            JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
            JOIN pg_catalog.pg_am am ON am.oid=c.relam
            CROSS JOIN pg_catalog.generate_series(1,256) member(position)
            LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid AND a.attnum=i.indkey[member.position-1]
            WHERE r.full_read AND member.position<=i.indnatts
            ORDER BY c.relname,member.position
            """;

    private OpenGaussCatalog() {}

    static RelationDetail read(Connection connection, String catalog, String schema, String table,
                                           String kind, boolean postgresProjection, boolean gaussDb) throws SQLException {
        var bounded = new AnalyticalCatalog.TextLimit();
        boolean full, generatedDefault, generatedAttribute, identity;
        String comment, view;
        try (var statement = JdbcCatalogQuery.query(connection, HEADER, schema, table);
             var rows = statement.executeQuery()) {
            if (!rows.next()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
            full = rows.getBoolean(1);
            comment = bounded.read(rows.getString(2));
            view = bounded.read(rows.getString(3));
            generatedDefault = rows.getBoolean(4);
            generatedAttribute = rows.getBoolean(5);
            identity = rows.getBoolean(6);
        }
        boolean generated = generatedDefault || generatedAttribute;
        List<String> unavailable = new ArrayList<>(List.of("onUpdateExpressions", "indexKeyAttributes"));
        if (!identity) unavailable.add("identityAttributes");
        if (kind.contains("VIEW") && view == null) unavailable.add("viewDefinition");
        if (!generated) unavailable.add("generatedExpressions");
        List<AnalyticalCatalog.Column> columns = new ArrayList<>();
        String generationColumn = generatedAttribute ? "a.attgenerated::text" : generatedDefault ? "d.adgencol::text" : "NULL::text";
        String columnSql = COLUMNS.formatted(generationColumn, identity ? "a.attidentity::text" : "NULL::text");
        try (var statement = JdbcCatalogQuery.query(connection, columnSql, schema, table);
             var rows = statement.executeQuery()) {
            while (rows.next()) {
                String physical = rows.getString(2);
                String expression = bounded.read(rows.getString(6));
                String generatedKind = rows.getString(7), identityKind = rows.getString(11);
                boolean isGenerated = "s".equals(generatedKind) || "v".equals(generatedKind);
                String attributes = "a".equals(identityKind) || "d".equals(identityKind) ? "IDENTITY"
                        : isGenerated ? "GENERATED" : null;
                var projection = postgresProjection
                        ? project(physical, rows.getString(8), rows.getString(9), rows.getString(10), gaussDb) : null;
                add(columns, new AnalyticalCatalog.Column(rows.getString(1), bounded.read(physical), rows.getInt(3),
                        !rows.getBoolean(4), bounded.read(rows.getString(5)), isGenerated ? null : expression,
                        isGenerated ? expression : null, attributes, projection));
            }
        }
        if (columns.isEmpty()) unavailable.add("columns");
        Map<String, Object> details = full ? keys(connection, schema, table, bounded, unavailable)
                : Map.of("primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of());
        if (!full) {
            unavailable.addAll(List.of("comment", "defaultExpressions", "primaryKeys", "foreignKeys", "constraints", "indexes"));
            if (generated) unavailable.add("generatedExpressions");
        }
        return new RelationDetail(schema, schema, new AnalyticalCatalog.Relation(catalog, table, kind, comment, view,
                List.copyOf(columns), details, List.copyOf(unavailable), bounded.truncated()));
    }

    private static Map<String, Object> keys(Connection connection, String schema, String table,
                                             AnalyticalCatalog.TextLimit bounded, List<String> unavailable) throws SQLException {
        List<Map<String, Object>> primary = new ArrayList<>(), foreign = new ArrayList<>(), constraints = new ArrayList<>(),
                indexes = new ArrayList<>();
        boolean foreignRestricted = false;
        try (var statement = JdbcCatalogQuery.query(connection, KEYS, schema, table); var rows = statement.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                if (++count > AnalyticalCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
                var item = new LinkedHashMap<String, Object>();
                item.put("name", rows.getString(2));
                item.put("column", rows.getString(3));
                item.put("position", rows.getString(4));
                if ("p".equals(rows.getString(1))) add(primary, Map.copyOf(item));
                else {
                    if (rows.getString(7) != null) {
                        item.put("referencedSchema", rows.getString(5));
                        item.put("referencedTable", rows.getString(6));
                        item.put("referencedColumn", rows.getString(7));
                    } else foreignRestricted = true;
                    add(foreign, Map.copyOf(item));
                }
            }
        }
        if (foreignRestricted) unavailable.add("foreignKeyReferences");
        try (var statement = JdbcCatalogQuery.query(connection, CONSTRAINTS, schema, table);
             var rows = statement.executeQuery()) {
            while (rows.next()) {
                var constraint = new LinkedHashMap<String, Object>();
                constraint.put("name", rows.getString(1));
                constraint.put("type", rows.getString(2));
                String definition = bounded.read(rows.getString(3));
                if (definition != null) constraint.put("definition", definition);
                add(constraints, Map.copyOf(constraint));
            }
        }
        try (var statement = JdbcCatalogQuery.query(connection, INDEXES, schema, table);
             var rows = statement.executeQuery()) {
            while (rows.next()) {
                var index = new LinkedHashMap<String, Object>();
                index.put("name", rows.getString(1));
                if (rows.getString(2) != null) index.put("column", rows.getString(2));
                index.put("position", rows.getString(3));
                index.put("method", rows.getString(4));
                index.put("unique", rows.getBoolean(5));
                index.put("primary", rows.getBoolean(6));
                index.put("valid", rows.getBoolean(7));
                String expression = bounded.read(rows.getString(8));
                if (expression != null) index.put("expression", expression);
                add(indexes, Map.copyOf(index));
            }
        }
        return Map.of("primaryKeys", List.copyOf(primary), "foreignKeys", List.copyOf(foreign),
                "constraints", List.copyOf(constraints), "indexes", List.copyOf(indexes));
    }

    private static <T> void add(List<T> items, T item) {
        if (items.size() == AnalyticalCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(item);
    }

    static AnalyticalCatalog.Projection project(String physical, String type, String namespace, String kind, boolean gaussDb) {
        if (physical == null || !"pg_catalog".equals(namespace) || !"b".equals(kind))
            return unsupported();
        if (gaussDb) {
            var character = GaussDbCharacterType.read(physical, type, namespace, kind);
            if (character != null)
                return character.reason() == null ? mapped(character.postgresType())
                        : review(character.postgresType(), character.reason());
            if (List.of("varchar", "varchar2", "nvarchar2").contains(type)) return unsupported();
        }
        return switch (type) {
            case "bool", "int2", "int4", "int8", "float4", "float8", "bytea", "uuid" -> mapped(physical);
            case "int1" -> mapped("smallint");
            case "numeric" -> physical.matches("numeric(?:\\([0-9]+,[0-9]+\\))?") ? mapped(physical)
                    : review("numeric", "CHECK_NATIVE_PRECISION");
            case "text", "varchar", "bpchar" -> review(physical, "CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS");
            case "nvarchar2", "clob" -> review("text", "CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS");
            case "blob", "raw" -> review("bytea", "CHECK_NATIVE_BINARY_SEMANTICS");
            case "json", "jsonb" -> review(physical, "CHECK_JSON_REPRESENTATION");
            case "date", "timestamp", "time" -> review(physical, "CHECK_SQL_COMPATIBILITY_MODE");
            case "timestamptz", "timetz" -> review(physical, "CHECK_SOURCE_TIME_ZONE");
            default -> unsupported();
        };
    }

    private static AnalyticalCatalog.Projection unsupported() {
        return new AnalyticalCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
    }

    private static AnalyticalCatalog.Projection mapped(String type) {
        return new AnalyticalCatalog.Projection(type, "MAPPED", null);
    }

    private static AnalyticalCatalog.Projection review(String type, String reason) {
        return new AnalyticalCatalog.Projection(type, "REVIEW_REQUIRED", reason);
    }
}
