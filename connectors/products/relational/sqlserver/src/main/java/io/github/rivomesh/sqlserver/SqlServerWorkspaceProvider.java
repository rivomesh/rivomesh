package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.AnalyticalCatalog;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public final class SqlServerWorkspaceProvider implements JdbcWorkspaceProvider, JdbcWorkspaceProvider.CatalogDialect {
    private static final Set<String> SQLSERVER_TEXT = Set.of("char", "varchar", "nchar", "nvarchar", "text", "ntext",
            "sysname", "bit", "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "real", "float",
            "smallmoney", "money", "date", "time", "datetime", "datetime2", "datetimeoffset", "smalldatetime",
            "uniqueidentifier");
    private static final Pattern SQLSERVER_DATABASE = Pattern.compile("(?i)(;databaseName=)(?:\\{(?:[^}]|}})*}|[^;]*)");
    private static final String SQLSERVER_RELATIONS = "o.type IN ('U', 'V') AND o.is_ms_shipped = 0";
    private static final String SQLSERVER_OBJECTS = "sys.objects AS o JOIN sys.schemas AS s ON s.schema_id = o.schema_id";
    private static final String SQLSERVER_QUALIFIED = "QUOTENAME(s.name) + N'.' + QUOTENAME(o.name)";
    private static final String SQLSERVER_PERMISSION_COLUMN = "CASE WHEN CHARINDEX(N'[', c.name) > 0"
                + " OR CHARINDEX(N']', c.name) > 0 OR CHARINDEX(N'\"', c.name) > 0 OR CHARINDEX(N'.', c.name) > 0"
                + " OR DATALENGTH(c.name) <> DATALENGTH(LTRIM(RTRIM(c.name))) THEN QUOTENAME(c.name) ELSE c.name END";

    private static final ConsoleText CONSOLE_TEXT = loadConsoleText();

    private static ConsoleText loadConsoleText() {
        try (var resource = SqlServerWorkspaceProvider.class.getResourceAsStream("connection-readiness.json")) {
            if (resource == null) throw new IllegalStateException("JDBC_CONSOLE_TEXT_MISSING");
            return io.github.rivomesh.cdc.Codec.JSON.readValue(resource, ConsoleText.class);
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("JDBC_CONSOLE_TEXT_INVALID", failure);
        }
    }

    @Override public ConsoleText jdbcConsoleText() { return CONSOLE_TEXT; }

    @Override public String product() { return "SQLSERVER"; }
    @Override public EditorDialect editorDialect() { return EditorDialect.SQL_SERVER; }

    @Override public boolean statementCancelled(SQLException failure) {
        return "HY008".equals(failure.getSQLState());
    }

    @Override public String driver() { return SqlServerTargetDialect.DRIVER; }
    @Override public String databaseListSql() {
        return "SELECT name FROM sys.databases WHERE state=0 AND HAS_DBACCESS(name)=1 ORDER BY name";
    }

    @Override public DatabaseSelection databaseSelection() {
        return (endpoint, database) -> {
            var named = SQLSERVER_DATABASE.matcher(endpoint);
            String property = ";databaseName={" + database.replace("}", "}}") + "}";
            return named.find() ? named.replaceFirst(java.util.regex.Matcher.quoteReplacement(property)) : endpoint + property;
        };
    }
    @Override public String currentDatabaseSql() { return "SELECT DB_NAME()"; }
    @Override public BoundRead boundRead() { return new BoundRead(128, false, true); }

    @Override public CatalogExecution catalogExecution(int seconds) { return new CatalogExecution(true, true, true, null, (seconds + 2) * 1000); }

    @Override public Map<String, String> observationProperties(int millis) {
        return Map.of("loginTimeout", Integer.toString(millis / 1000),
                "socketTimeout", Integer.toString(millis + 2000), "cancelQueryTimeout", "2");
    }

    @Override public String orderedName(String expression) { return "CONVERT(varbinary(256), " + expression + ")"; }
    @Override public boolean canPreview(String kind) { return "TABLE".equals(kind); }

    @Override public String previewValue(String field, String type, int limit) {
        return type != null && SQLSERVER_TEXT.contains(type)
                ? "LEFT(CONVERT(nvarchar(max), " + field + "), " + ((limit - 1) * 2 + 1) + ")" : "NULL";
    }

    @Override public boolean visibleCatalog(String name) {
        return !Set.of("master", "model", "msdb", "tempdb", "mssqlsystemresource").contains(name);
    }

    @Override public boolean visibleSchema(String name) { return !Set.of("sys", "information_schema").contains(name); }

    @Override public SelectLimit selectLimit() { return SelectLimit.TOP; }

    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT TOP (1) 1 FROM sys.schemas",
                "SELECT TOP (1) 1 FROM sys.schemas WHERE name = ?", false);
    }

    @Override public SourceReadiness sourceReadiness() {
        return new SourceReadiness("""
                SELECT is_cdc_enabled, snapshot_isolation_state, is_read_only
                FROM sys.databases WHERE database_id = DB_ID()
                """, List.of(
                new SourceCondition("SQLSERVER_DATABASE_CDC", "SQLSERVER_DATABASE_CDC_ENABLED",
                        "SQLSERVER_DATABASE_CDC_DISABLED", "ENABLE_SQLSERVER_DATABASE_CDC", row -> readBoolean(row, 1)),
                new SourceCondition("SQLSERVER_SNAPSHOT_ISOLATION", "SQLSERVER_SNAPSHOT_ISOLATION_ENABLED",
                        "SQLSERVER_SNAPSHOT_ISOLATION_UNAVAILABLE", "ENABLE_SQLSERVER_SNAPSHOT_ISOLATION", row -> {
                    int state = row.getInt(2);
                    return row.wasNull() ? null : state == 1;
                }),
                new SourceCondition("SQLSERVER_WRITABLE_DATABASE", "SQLSERVER_DATABASE_READ_WRITE",
                        "SQLSERVER_DATABASE_READ_ONLY", "SELECT_SQLSERVER_WRITABLE_DATABASE", row -> {
                    Boolean readOnly = readBoolean(row, 3);
                    return readOnly == null ? null : !readOnly;
                })));
    }

    private static Boolean readBoolean(ResultSet row, int column) throws SQLException {
        boolean value = row.getBoolean(column);
        return row.wasNull() ? null : value;
    }

    @Override public String roleFailure(SQLException failure) {
        return switch (failure.getErrorCode()) {
            case 229, 916 -> "METADATA_ACCESS_DENIED";
            default -> null;
        };
    }

    @Override public String catalogFailure(SQLException failure) {
        return switch (failure.getErrorCode()) {
            case 1222 -> "CONNECTION_EXPLORER_TIMEOUT";
            case 18456 -> "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
            case 229, 230, 916 -> "CONNECTION_EXPLORER_FORBIDDEN";
            default -> null;
        };
    }

    @Override public CatalogDialect catalogDialect() { return this; }

    private String match(String name) { return orderedName(name) + " = " + orderedName("?"); }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schemaName, String table, boolean preview) {
        if (kind == ObjectKind.SCHEMA) {
            String visible = "(HAS_PERMS_BY_NAME(QUOTENAME(s.name), 'SCHEMA', 'ANY') = 1"
                    + " OR EXISTS (SELECT 1 FROM sys.objects AS o WHERE o.schema_id = s.schema_id AND "
                    + SQLSERVER_RELATIONS + "))";
            return new CatalogQuery("sys.schemas AS s", "s.name", "NULL", "NULL", List.of(visible), List.of());
        }
        String schema = match("s.name");
        if (kind == ObjectKind.TABLE) {
            return new CatalogQuery(SQLSERVER_OBJECTS, "o.name", "CASE o.type WHEN 'U' THEN 'TABLE' ELSE 'VIEW' END",
                    "NULL", List.of(schema, SQLSERVER_RELATIONS), List.of(schemaName));
        }
        var columns = new ArrayList<>(List.of(schema, match("o.name"), SQLSERVER_RELATIONS, "c.is_hidden = 0"));
        String type = "t.name";
        if (preview) {
            columns.add("o.type = 'U' AND c.is_computed = 0");
            // HAS_PERMS_BY_NAME takes a sysname. Never let a truncated qualified name stand in for the object.
            columns.add("DATALENGTH(" + SQLSERVER_QUALIFIED + ") <= 256");
            columns.add("DATALENGTH(" + SQLSERVER_PERMISSION_COLUMN + ") <= 256");
            columns.add("HAS_PERMS_BY_NAME(" + SQLSERVER_QUALIFIED + ", 'OBJECT', 'SELECT', "
                    + SQLSERVER_PERMISSION_COLUMN + ", 'COLUMN') = 1");
            type = "CASE WHEN t.is_user_defined = 0 AND t.is_assembly_type = 0 AND c.encryption_type IS NULL THEN t.name END";
        }
        return new CatalogQuery(SQLSERVER_OBJECTS + " JOIN sys.columns AS c ON c.object_id = o.object_id"
                + " LEFT JOIN sys.types AS t ON t.user_type_id = c.user_type_id", "c.name", type, "c.column_id",
                columns, List.of(schemaName, table));
    }

    @Override public RelationSql relationSql() {
        return new RelationSql("""
                SELECT CONVERT(nvarchar(max), ep.value), m.definition
                FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
                LEFT JOIN sys.sql_modules m ON m.object_id=o.object_id
                LEFT JOIN sys.extended_properties ep ON ep.class=1 AND ep.major_id=o.object_id
                    AND ep.minor_id=0 AND ep.name=N'MS_Description'
                WHERE CONVERT(varbinary(256),s.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND CONVERT(varbinary(256),o.name)=CONVERT(varbinary(256),CONVERT(nvarchar(128),?))
                    AND o.type IN ('U','V') AND o.is_ms_shipped=0
                """, """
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
                """);
    }

    @Override public AnalyticalCatalog.Projection postgresProjection(String type) {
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
            default -> new AnalyticalCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }


    private static AnalyticalCatalog.Projection mapped(String type) {
        return new AnalyticalCatalog.Projection(type, "MAPPED", null);
    }

    private static AnalyticalCatalog.Projection review(String type, String reason) {
        return new AnalyticalCatalog.Projection(type, "REVIEW_REQUIRED", reason);
    }
}
