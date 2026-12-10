package io.github.rivomesh.oracle;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.AnalyticalCatalog;

import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class OracleWorkspaceProvider implements JdbcWorkspaceProvider, JdbcWorkspaceProvider.CatalogDialect {
    private static final Set<String> ORACLE_TEXT = Set.of("CHAR", "VARCHAR2", "NCHAR", "NVARCHAR2");
    private static final Set<String> ORACLE_SCALARS = Set.of("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "DATE");
    private static final String ORACLE_OBJECTS = "object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW')";
        private static final String ORACLE_TABLES = """
                (SELECT owner, object_name,
                        CASE MAX(CASE object_type WHEN 'MATERIALIZED VIEW' THEN 3 WHEN 'VIEW' THEN 2 ELSE 1 END)
                            WHEN 3 THEN 'MATERIALIZED VIEW' WHEN 2 THEN 'VIEW' ELSE 'TABLE' END AS object_kind
                   FROM all_objects
                  WHERE %s
                  GROUP BY owner, object_name)
                """.formatted(ORACLE_OBJECTS);


    private static final ConsoleText CONSOLE_TEXT = loadConsoleText();

    private static ConsoleText loadConsoleText() {
        try (var resource = OracleWorkspaceProvider.class.getResourceAsStream("connection-readiness.json")) {
            if (resource == null) throw new IllegalStateException("JDBC_CONSOLE_TEXT_MISSING");
            return io.github.rivomesh.cdc.Codec.JSON.readValue(resource, ConsoleText.class);
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("JDBC_CONSOLE_TEXT_INVALID", failure);
        }
    }

    @Override public ConsoleText jdbcConsoleText() { return CONSOLE_TEXT; }

    @Override public String product() { return "ORACLE"; }
    @Override public EditorDialect editorDialect() { return EditorDialect.ORACLE; }

    @Override public boolean statementCancelled(SQLException failure) {
        return failure.getErrorCode() == 1013;
    }

    @Override public String driver() { return "oracle.jdbc.OracleDriver"; }
    @Override public String databaseListSql() { return currentDatabaseSql(); }
    @Override public String currentDatabaseSql() { return "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM dual"; }
    @Override public BoundRead boundRead() { return new BoundRead(256, false, true); }

    @Override public CatalogExecution catalogExecution(int seconds) {
        return new CatalogExecution(false, false, false, "SET TRANSACTION READ ONLY", seconds * 1000);
    }

    @Override public Map<String, String> observationProperties(int millis) {
        return Map.of("oracle.net.CONNECT_TIMEOUT", Integer.toString(millis), "oracle.jdbc.ReadTimeout", Integer.toString(millis));
    }

    @Override public Map<String, String> executionProperties(int timeoutSeconds) {
        // Allow the JDBC statement deadline and its in-band cancel response before closing the socket.
        return Map.of("oracle.net.disableOob", "true",
                "oracle.jdbc.ReadTimeout", Integer.toString((timeoutSeconds + 2) * 1000));
    }

    @Override public String orderedName(String expression) { return "NLSSORT(" + expression + ", 'NLS_SORT=BINARY')"; }
    @Override public boolean canPreview(String kind) { return true; }

    @Override public String previewValue(String field, String type, int limit) {
        if (type == null) return "NULL";
        if (ORACLE_TEXT.contains(type)) return "SUBSTR(" + field + ", 1, " + limit + ")";
        if (ORACLE_SCALARS.contains(type) || type.startsWith("TIMESTAMP(") || type.startsWith("INTERVAL "))
            return "SUBSTR(TO_CHAR(" + field + "), 1, " + limit + ")";
        return "NULL";
    }

    @Override public boolean visibleSchema(String name) {
        return !Set.of("sys", "system", "xdb", "mdsys", "ctxsys", "ordsys", "orddata", "ordplugins",
                        "wmsys", "dbsnmp", "audsys", "outln", "gsmadmin_internal", "dvsys", "dvf", "lbacsys",
                        "olapsys", "sysman", "ojvmsys", "appqossys", "apex_public_user", "flows_files", "ggsys",
                        "sysbackup", "sysdg", "syskm", "sysrac", "c##cloud$service").contains(name)
                        && !name.matches("apex_[0-9]{6}");
    }

    @Override public SelectLimit selectLimit() { return SelectLimit.FETCH_FIRST; }

    @Override public RoleSql roleSql() {
        return new RoleSql("SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM SYS.DUAL",
                "SELECT 1 FROM SYS.ALL_USERS WHERE ROWNUM = 1",
                "SELECT 1 FROM SYS.ALL_USERS WHERE username = ? AND ROWNUM = 1", false);
    }

    @Override public String roleFailure(SQLException failure) {
        return switch (failure.getErrorCode()) {
            case 1013 -> "METADATA_DEADLINE_EXCEEDED";
            case 1031 -> "METADATA_ACCESS_DENIED";
            default -> null;
        };
    }

    @Override public SourceDatabaseCheck sourceDatabaseCheck() {
        return new SourceDatabaseCheck("ORACLE_CDB_ROOT", "CDB$ROOT",
                "ORACLE_ROOT_CONTAINER_OBSERVED", "ORACLE_ROOT_CONTAINER_MISMATCH", "SELECT_ORACLE_ROOT_CONNECTION");
    }

    @Override public List<SourceReadiness> sourceReadinessChecks() {
        return List.of(
                new SourceReadiness("""
                        SELECT log_mode, database_role, open_mode, force_logging, supplemental_log_data_min
                        FROM SYS.V_$DATABASE
                        """, List.of(
                        new SourceCondition("ORACLE_ARCHIVELOG_PRIMARY", "ORACLE_ARCHIVELOG_PRIMARY_OBSERVED",
                                "ORACLE_ARCHIVELOG_PRIMARY_REQUIREMENT_MISSING", "REVIEW_ORACLE_ARCHIVELOG_PRIMARY",
                                row -> all(equal("ARCHIVELOG", row.getString(1)), equal("PRIMARY", row.getString(2)),
                                        equal("READ WRITE", row.getString(3)))),
                        new SourceCondition("ORACLE_FORCE_SUPPLEMENTAL_LOGGING", "ORACLE_FORCE_AND_MINIMUM_SUPPLEMENTAL_LOGGING_ENABLED",
                                "ORACLE_FORCE_OR_SUPPLEMENTAL_LOGGING_MISSING", "REVIEW_ORACLE_FORCE_SUPPLEMENTAL_LOGGING",
                                row -> {
                                    String supplemental = row.getString(5);
                                    return all(equal("YES", row.getString(4)), supplemental == null ? null
                                            : "YES".equalsIgnoreCase(supplemental) || "IMPLICIT".equalsIgnoreCase(supplemental));
                                }))),
                new SourceReadiness("""
                        SELECT CASE WHEN SYS_CONTEXT('USERENV','ISDBA') = 'TRUE'
                               OR EXISTS (SELECT 1 FROM SYS.SESSION_PRIVS WHERE privilege = 'LOGMINING')
                               THEN 1 ELSE 0 END FROM SYS.DUAL
                        """, List.of(new SourceCondition("ORACLE_LOGMINER_PRIVILEGE", "ORACLE_LOGMINING_OR_SYSDBA",
                        "ORACLE_LOGMINING_PRIVILEGE_MISSING", "REVIEW_ORACLE_LOGMINING_PRIVILEGE", row -> {
                            boolean granted = row.getBoolean(1);
                            return row.wasNull() ? null : granted;
                        }))),
                new SourceReadiness("""
                        SELECT 1 FROM SYS.ALL_PROCEDURES
                        WHERE owner = 'SYS' AND object_name = 'DBMS_LOGMNR' AND procedure_name = 'START_LOGMNR' AND ROWNUM = 1
                        """, List.of(new SourceCondition("ORACLE_LOGMINER_METADATA", "ORACLE_LOGMINER_PROCEDURE_VISIBLE",
                        "ORACLE_LOGMINER_PROCEDURE_UNAVAILABLE", "REVIEW_METADATA_ACCESS", row -> true))),
                new SourceReadiness("""
                        SELECT 1 FROM SYS.V_$ARCHIVED_LOG
                        WHERE archived = 'YES' AND status = 'A' AND deleted = 'NO' AND name IS NOT NULL AND ROWNUM = 1
                        """, List.of(new SourceCondition("ORACLE_ARCHIVE_METADATA", "ORACLE_AVAILABLE_ARCHIVE_RECORD_OBSERVED",
                        "ORACLE_AVAILABLE_ARCHIVE_RECORD_NOT_OBSERVED", "REVIEW_ORACLE_ARCHIVE_RETENTION", row -> true))));
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }

    private static Boolean all(Boolean... conditions) {
        boolean incomplete = false;
        for (Boolean condition : conditions) {
            if (Boolean.FALSE.equals(condition)) return false;
            if (condition == null) incomplete = true;
        }
        return incomplete ? null : Boolean.TRUE;
    }

    @Override public String catalogFailure(SQLException failure) {
        if (new io.github.rivomesh.OracleJdbcSession().endpointPolicy().tlsRejected(failure)) return "CONNECTION_TLS_REJECTED";
        return switch (failure.getErrorCode()) {
            case 1013 -> "CONNECTION_EXPLORER_TIMEOUT";
            case 1017 -> "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
            case 942, 1031 -> "CONNECTION_EXPLORER_FORBIDDEN";
            default -> null;
        };
    }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("(SELECT DISTINCT owner FROM all_objects WHERE " + ORACLE_OBJECTS + ")",
                    "owner", "NULL", "NULL", List.of(), List.of());
            case TABLE -> new CatalogQuery(ORACLE_TABLES, "object_name", "object_kind", "NULL",
                    List.of(match("owner")), List.of(schema));
            case COLUMN -> new CatalogQuery("all_tab_columns", "column_name", "data_type", "column_id",
                    List.of(match("owner"), match("table_name"), "column_id IS NOT NULL"), List.of(schema, table));
        };
    }

    @Override public CatalogDialect catalogDialect() { return this; }

    private String match(String name) { return orderedName(name) + " = " + orderedName("?"); }

    @Override public RelationSql relationSql() {
        return new RelationSql("""
                SELECT comments, NULL FROM all_tab_comments WHERE owner=? AND table_name=?
                """, """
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
                """,
                "SELECT text FROM all_views WHERE owner=? AND view_name=?",
                "SELECT query FROM all_mviews WHERE owner=? AND mview_name=?", true);
    }

    @Override public AnalyticalCatalog.Projection postgresProjection(String type) {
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
