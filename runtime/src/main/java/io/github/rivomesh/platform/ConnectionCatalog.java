package io.github.rivomesh.platform;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Relation details for saved connections. Native names remain the identifiers used in requests. */
final class ConnectionCatalog {
    enum Format { NATIVE, POSTGRESQL }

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

    static boolean supports(String product) {
        return List.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "POSTGRESQL", "SQLSERVER", "ORACLE", "OPENGAUSS", "GAUSSDB", "OCEANBASE", "CLICKHOUSE", "DORIS",
                "HIVE", "KINGBASE", "GBASE_8C", "DM", "IBM_DB2").contains(product) || GbaseCatalog.supports(product);
    }

    static Relation read(Connection connection, String product, String catalog, String schema,
                         String table, String kind, Format format, boolean standaloneGaussDb) throws SQLException {
        if (standaloneGaussDb || List.of("OPENGAUSS", "KINGBASE", "GBASE_8C").contains(product))
            return OpenGaussCatalog.read(connection, catalog, schema, table, kind, format, standaloneGaussDb);
        if ("GAUSSDB".equals(product)) return DistributedGaussCatalog.read(connection, catalog, schema, table, kind, format);
        if ("DM".equals(product)) return DmCatalog.read(connection, catalog, schema, table, kind, format);
        if ("IBM_DB2".equals(product)) return Db2Catalog.read(connection, catalog, schema, table, kind, format);
        var target = TargetProduct.valueOf(product);
        boolean mysql = target.mysqlDialect();
        boolean sqlServer = "SQLSERVER".equals(product);
        boolean oracle = "ORACLE".equals(product);
        String namespace = mysql ? catalog : schema;
        var detail = new LinkedHashMap<>(DatabaseStructure.describeConnection(connection, target, catalog, schema, table));
        detail.remove("name");
        detail.remove("type");
        detail.remove("columns");
        var unavailable = new ArrayList<String>();
        if (detail.remove("unavailable") instanceof List<?> categories)
            categories.forEach(category -> unavailable.add(category.toString()));

        String definitionSql = sqlServer ? """
                SELECT CONVERT(nvarchar(max), ep.value), m.definition
                FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
                LEFT JOIN sys.sql_modules m ON m.object_id=o.object_id
                LEFT JOIN sys.extended_properties ep ON ep.class=1 AND ep.major_id=o.object_id
                    AND ep.minor_id=0 AND ep.name=N'MS_Description'
                WHERE CONVERT(varbinary(256),s.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND CONVERT(varbinary(256),o.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND o.type IN ('U','V') AND o.is_ms_shipped=0
                """ : oracle ? """
                SELECT comments, NULL FROM all_tab_comments WHERE owner=? AND table_name=?
                """ : mysql ? """
                SELECT t.TABLE_COMMENT,v.VIEW_DEFINITION
                FROM information_schema.TABLES t
                LEFT JOIN information_schema.VIEWS v ON BINARY t.TABLE_SCHEMA=BINARY v.TABLE_SCHEMA
                    AND BINARY t.TABLE_NAME=BINARY v.TABLE_NAME
                WHERE BINARY t.TABLE_SCHEMA=BINARY ? AND BINARY t.TABLE_NAME=BINARY ?
                """ : """
                SELECT pg_catalog.obj_description(c.oid,'pg_class'),
                       CASE WHEN c.relkind IN ('v','m') THEN pg_catalog.pg_get_viewdef(c.oid,true) END
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=?
                """;
        String comment = null, definition = null;
        try (var query = query(connection, definitionSql, namespace, table); var row = query.executeQuery()) {
            if (row.next()) {
                comment = row.getString(1);
                definition = row.getString(2);
            }
        }
        var bounded = new TextLimit();
        if (oracle && kind.contains("VIEW")) {
            String textSql = kind.equals("MATERIALIZED VIEW")
                    ? "SELECT query FROM all_mviews WHERE owner=? AND mview_name=?"
                    : "SELECT text FROM all_views WHERE owner=? AND view_name=?";
            try (var statement = query(connection, textSql, namespace, table);
                 var rows = statement.executeQuery()) {
                if (rows.next()) definition = bounded.readLong(rows, 1);
            }
        }
        if (kind.contains("VIEW") && definition == null) unavailable.add("viewDefinition");

        String columnSql = sqlServer ? """
                SELECT c.name,
                       CASE WHEN t.is_user_defined=1
                           THEN QUOTENAME(SCHEMA_NAME(t.schema_id))+N'.'+QUOTENAME(t.name)
                           WHEN t.name IN ('decimal','numeric')
                           THEN CONCAT(t.name,'(',c.precision,',',c.scale,')')
                           WHEN t.name IN ('varchar','char','varbinary','binary','nvarchar','nchar')
                           THEN CONCAT(t.name,'(',CASE WHEN c.max_length<0 THEN 'max' ELSE
                               CONVERT(varchar(12),c.max_length / CASE WHEN t.name IN ('nchar','nvarchar') THEN 2 ELSE 1 END)
                               END,')')
                           WHEN t.name IN ('datetime2','datetimeoffset','time')
                           THEN CONCAT(t.name,'(',c.scale,')') ELSE t.name END,
                       c.column_id,CASE WHEN c.is_nullable=1 THEN 'YES' ELSE 'NO' END,
                       CONVERT(nvarchar(max), ep.value), d.definition, k.definition,
                       CASE WHEN c.is_identity=1 THEN 'IDENTITY' WHEN k.is_persisted=1 THEN 'PERSISTED'
                           WHEN c.is_computed=1 THEN 'COMPUTED' WHEN c.encryption_type IS NOT NULL THEN 'ENCRYPTED'
                           WHEN c.generated_always_type>0 THEN c.generated_always_type_desc END
                FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
                JOIN sys.columns c ON c.object_id=o.object_id
                LEFT JOIN sys.types t ON t.user_type_id=c.user_type_id
                LEFT JOIN sys.default_constraints d ON d.object_id=c.default_object_id
                LEFT JOIN sys.computed_columns k ON k.object_id=c.object_id AND k.column_id=c.column_id
                LEFT JOIN sys.extended_properties ep ON ep.class=1 AND ep.major_id=c.object_id
                    AND ep.minor_id=c.column_id AND ep.name=N'MS_Description'
                WHERE CONVERT(varbinary(256),s.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND CONVERT(varbinary(256),o.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND o.type IN ('U','V') AND o.is_ms_shipped=0 AND c.is_hidden=0 ORDER BY c.column_id
                """ : oracle ? """
                SELECT a.column_name,
                       CASE WHEN a.data_type_owner IS NOT NULL THEN a.data_type_owner||'.'||a.data_type
                            WHEN a.data_type='NUMBER' AND a.data_precision IS NOT NULL
                                THEN a.data_type||'('||a.data_precision||','||a.data_scale||')'
                            WHEN a.data_type='NUMBER' AND a.data_scale IS NOT NULL
                                THEN a.data_type||'(*,'||a.data_scale||')'
                            WHEN a.data_type IN ('VARCHAR2','CHAR') THEN a.data_type||'('||a.char_length||
                                CASE WHEN a.char_used='C' THEN ' CHAR)' ELSE ' BYTE)' END
                            WHEN a.data_type IN ('NVARCHAR2','NCHAR') THEN a.data_type||'('||a.char_length||')'
                            WHEN a.data_type='RAW' THEN a.data_type||'('||a.data_length||')'
                            ELSE a.data_type END,
                       a.column_id,CASE WHEN a.nullable='Y' THEN 'YES' ELSE 'NO' END,c.comments,
                       CASE WHEN a.identity_column='YES' THEN 'IDENTITY'
                            WHEN a.virtual_column='YES' THEN 'VIRTUAL'
                            WHEN a.default_on_null='YES' THEN 'DEFAULT_ON_NULL' END,a.data_default
                FROM all_tab_cols a LEFT JOIN all_col_comments c
                    ON c.owner=a.owner AND c.table_name=a.table_name AND c.column_name=a.column_name
                WHERE a.owner=? AND a.table_name=? AND a.column_id IS NOT NULL AND a.hidden_column='NO'
                ORDER BY a.column_id
                """ : mysql ? """
                SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION,IS_NULLABLE,COLUMN_COMMENT,COLUMN_DEFAULT,
                       NULLIF(GENERATION_EXPRESSION,''),EXTRA
                FROM information_schema.COLUMNS
                WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?
                ORDER BY ORDINAL_POSITION
                """ : """
                SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnum,
                       CASE WHEN a.attnotnull OR t.typnotnull THEN 'NO' ELSE 'YES' END,
                       pg_catalog.col_description(c.oid,a.attnum),
                       CASE WHEN a.attgenerated='' THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,
                       CASE WHEN a.attgenerated<>'' THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,
                       CASE WHEN a.attidentity<>'' THEN 'IDENTITY' WHEN a.attgenerated<>'' THEN 'GENERATED' END
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
                JOIN information_schema.columns v ON v.table_schema=n.nspname AND v.table_name=c.relname
                    AND v.column_name=a.attname
                JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
                LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
                WHERE n.nspname=? AND c.relname=? AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum
                """;
        List<Column> columns = new ArrayList<>();
        try (var query = query(connection, columnSql, namespace, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                if (columns.size() == ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
                String name = rows.getString(1), nativeType = rows.getString(2);
                int position = rows.getInt(3);
                boolean nullable = "YES".equals(rows.getString(4));
                String columnComment = bounded.read(rows.getString(5));
                String attributes, defaultExpression, generatedExpression;
                if (oracle) {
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
                        format == Format.POSTGRESQL ? project(product, nativeType) : null));
            }
        }
        if (columns.isEmpty()) unavailable.add("columns");
        return new Relation(catalog, schema, mysql && format == Format.POSTGRESQL ? "public" : schema, table, kind,
                format, bounded.read(comment), bounded.read(definition), List.copyOf(columns), Map.copyOf(detail),
                List.copyOf(unavailable), bounded.truncated);
    }

    static java.sql.PreparedStatement query(Connection connection, String sql, String namespace, String table)
            throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setQueryTimeout(5);
            query.setMaxRows(ROW_LIMIT + 1);
            query.setString(1, namespace);
            query.setString(2, table);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static Projection project(String product, String type) {
        if (type == null || type.isBlank()) return new Projection(null, "UNMAPPED", "NATIVE_TYPE_UNAVAILABLE");
        if ("POSTGRESQL".equals(product)) return new Projection(type, "NATIVE", null);
        if ("SQLSERVER".equals(product)) return projectSqlServer(type);
        if ("ORACLE".equals(product)) return projectOracle(type);
        String normalized = type.toLowerCase(Locale.ROOT);
        String base = normalized.split("[ (]", 2)[0];
        boolean unsigned = normalized.contains(" unsigned");
        return switch (base) {
            case "tinyint" -> mapped("smallint");
            case "smallint" -> mapped(unsigned ? "integer" : "smallint");
            case "mediumint" -> mapped("integer");
            case "int", "integer" -> mapped(unsigned ? "bigint" : "integer");
            case "bigint" -> mapped(unsigned ? "numeric(20,0)" : "bigint");
            case "decimal", "numeric" -> mapped(normalized.replace(" unsigned", "").replace(" zerofill", ""));
            case "float" -> review("real", "CHECK_NATIVE_PRECISION");
            case "double" -> mapped("double precision");
            case "char", "varchar" -> review(normalized, "CHECK_COLLATION");
            case "text", "tinytext", "mediumtext", "longtext" -> review("text", "CHECK_COLLATION");
            case "enum", "set" -> review("text", "CHECK_ALLOWED_VALUES");
            case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob" -> mapped("bytea");
            case "json" -> review("jsonb", "CHECK_JSON_REPRESENTATION");
            case "date" -> review("date", "CHECK_ZERO_DATE");
            case "datetime" -> review(normalized.replaceFirst("datetime", "timestamp"), "CHECK_ZERO_DATE");
            case "timestamp" -> review(normalized.replaceFirst("timestamp", "timestamptz"), "CHECK_SOURCE_TIME_ZONE");
            case "time" -> review("interval", "MYSQL_TIME_IS_SIGNED_DURATION");
            case "year" -> mapped("smallint");
            default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static Projection projectSqlServer(String type) {
        String normalized = type.toLowerCase(Locale.ROOT);
        String base = normalized.split("[ (]", 2)[0];
        return switch (base) {
            case "tinyint" -> review("smallint", "CHECK_UNSIGNED_RANGE");
            case "bit" -> mapped("boolean");
            case "smallint", "bigint", "int", "date", "real", "xml" -> mapped(base.equals("int") ? "integer" : base);
            case "decimal", "numeric" -> mapped(normalized);
            case "money" -> review("numeric(19,4)", "CHECK_NATIVE_PRECISION");
            case "smallmoney" -> review("numeric(10,4)", "CHECK_NATIVE_PRECISION");
            case "float" -> review("double precision", "CHECK_NATIVE_PRECISION");
            case "char", "nchar", "varchar", "nvarchar", "text", "ntext" ->
                    review("text", "CHECK_COLLATION");
            case "datetime", "smalldatetime", "datetime2" -> review("timestamp", "CHECK_NATIVE_PRECISION");
            case "datetimeoffset" -> review("timestamptz", "CHECK_SOURCE_TIME_ZONE");
            case "time" -> review("time", "CHECK_NATIVE_PRECISION");
            case "binary", "varbinary", "image", "timestamp", "rowversion" -> mapped("bytea");
            case "uniqueidentifier" -> mapped("uuid");
            default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static Projection projectOracle(String type) {
        String normalized = type.toLowerCase(Locale.ROOT);
        if (normalized.startsWith("timestamp"))
            return normalized.contains("time zone") ? review("timestamptz", "CHECK_SOURCE_TIME_ZONE")
                    : review("timestamp", "CHECK_NATIVE_PRECISION");
        if (normalized.startsWith("interval")) return review("interval", "CHECK_NATIVE_PRECISION");
        if (normalized.startsWith("number(") && normalized.contains("*"))
            return review("numeric", "CHECK_NATIVE_PRECISION");
        String base = normalized.split("[ (]", 2)[0];
        return switch (base) {
            case "number" -> mapped(normalized.replaceFirst("number", "numeric"));
            case "date" -> review("timestamp(0)", "ORACLE_DATE_INCLUDES_TIME");
            case "char", "nchar", "varchar2", "nvarchar2", "clob", "nclob" ->
                    review("text", "CHECK_COLLATION");
            case "raw", "blob" -> mapped("bytea");
            case "binary_float" -> mapped("real");
            case "binary_double" -> mapped("double precision");
            case "float" -> review("numeric", "CHECK_NATIVE_PRECISION");
            case "json" -> review("jsonb", "CHECK_JSON_REPRESENTATION");
            case "xmltype" -> review("xml", "CHECK_XML_REPRESENTATION");
            default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static Projection mapped(String type) { return new Projection(type, "MAPPED", null); }

    private static Projection review(String type, String reason) {
        return new Projection(type, "REVIEW_REQUIRED", reason);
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
