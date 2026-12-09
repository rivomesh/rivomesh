package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;

import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

public final class PostgresqlWorkspaceProvider implements JdbcWorkspaceProvider {
    private static final ConsoleText CONSOLE_TEXT = loadConsoleText();

    private static final RelationSql RELATION_SQL = new RelationSql("""
                SELECT pg_catalog.obj_description(c.oid,'pg_class'),
                       CASE WHEN c.relkind IN ('v','m') THEN pg_catalog.pg_get_viewdef(c.oid,true) END
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=?
                """, """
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
                """);

    @Override public ConsoleText jdbcConsoleText() { return CONSOLE_TEXT; }

    private static ConsoleText loadConsoleText() {
        try (var input = PostgresqlWorkspaceProvider.class.getResourceAsStream("/META-INF/rivomesh/postgresql/console-text.json")) {
            if (input == null) return null;
            return Codec.JSON.readValue(input, ConsoleText.class);
        } catch (IOException malformed) {
            throw new IllegalStateException("JDBC_WORKSPACE_CONSOLE_TEXT_INVALID", malformed);
        }
    }

    @Override public String product() { return PostgresqlTargetProvider.PRODUCT; }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        return new ConnectionProfile("PostgreSQL", "https://www.postgresql.org/", "jdbc:postgresql://",
                "jdbc:postgresql://pg.example:5432/database",
                "jdbc:postgresql://127.0.0.1:5432/business?connectTimeout=10&socketTimeout=30",
                "(?:17|18)(?:[.][0-9]{1,3})?", CatalogProtocol.PG, true);
    }

    @Override public CatalogEvidence jdbcCatalogEvidence(Role role) {
        var modes = List.of(Mode.SNAPSHOT, Mode.INCREMENTAL);
        return switch (role) {
            case SOURCE -> new CatalogEvidence(Status.VERIFIED,
                    "17.12 and 18.7 pgoutput: synchronized-slot failover and required-WAL loss verified on both. 18.7 preserves stored generated columns and refuses the old timeline. 17.12 has 18 version-specific native destination profiles.",
                    "17.12 和 18.7 的 pgoutput 已验证同步复制槽切换及所需 WAL 缺失时拒绝续传。18.7 保留存储生成列并拒绝旧时间线。17.12 已验证 18 种目标档案。",
                    List.of(new Profile("17.12", "SYNCHRONIZED_SLOT_PROMOTION", modes),
                            new Profile("18.7", "SYNCHRONIZED_SLOT_PROMOTION", modes)));
            case SINK -> new CatalogEvidence(Status.AVAILABLE,
                    "PostgreSQL 17.12 snapshot / CDC / restart / JSON verified",
                    "17.12 已验证全量、增量、重启续传和 JSON。",
                    List.of(new Profile("17.12", "STANDALONE", modes)));
            default -> null;
        };
    }

    @Override public String driver() { return "org.postgresql.Driver"; }

    @Override public String databaseListSql() {
        return """
                SELECT datname FROM pg_catalog.pg_database
                WHERE datallowconn AND (NOT datistemplate OR datname=pg_catalog.current_database())
                  AND pg_catalog.has_database_privilege(oid,'CONNECT')
                ORDER BY datname
                """;
    }

    @Override public String currentDatabaseSql() { return "SELECT pg_catalog.current_database()"; }

    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1", """
                SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
                FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
                """, true);
    }

    @Override public CatalogDialect catalogDialect() { return PgWorkspaceCatalog.INSTANCE; }

    @Override public Boolean legacyRelationalPeer() { return true; }

    @Override public RelationSql relationSql() { return RELATION_SQL; }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        var dialect = catalogDialect();
        String selectedSchema = dialect.orderedName("table_schema") + " = " + dialect.orderedName("?");
        String selectedTable = dialect.orderedName("table_name") + " = " + dialect.orderedName("?");
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("information_schema.schemata", "schema_name", "NULL", "NULL",
                    List.of(), List.of());
            case TABLE -> new CatalogQuery("information_schema.tables", "table_name", "table_type", "NULL",
                    List.of(selectedSchema), List.of(schema));
            case COLUMN -> {
                String canSelect = "pg_catalog.has_column_privilege(pg_catalog.format('%I.%I', table_schema, table_name), column_name, 'SELECT')";
                var predicates = preview ? List.of(selectedSchema, selectedTable, canSelect)
                        : List.of(selectedSchema, selectedTable);
                yield new CatalogQuery("information_schema.columns", "column_name", "data_type", "ordinal_position",
                        predicates, List.of(schema, table));
            }
        };
    }

    @Override public boolean visibleCatalog(String name) {
        return !Set.of("template0", "template1").contains(name);
    }

    @Override public boolean visibleSchema(String name) {
        return !Set.of("pg_catalog", "pg_toast", "information_schema").contains(name)
                && !name.startsWith("pg_temp_") && !name.startsWith("pg_toast_temp_");
    }

    @Override public SourceReadiness sourceReadiness() {
        return new SourceReadiness("""
                SELECT pg_catalog.current_setting('wal_level'), pg_catalog.pg_is_in_recovery(),
                       r.rolreplication OR r.rolsuper,
                       pg_catalog.current_setting('server_version_num')::pg_catalog.int4,
                       pg_catalog.current_setting('server_encoding')
                FROM pg_catalog.pg_roles r WHERE r.rolname = SESSION_USER
                """, List.of(
                new SourceCondition("POSTGRESQL_LOGICAL_WAL", "POSTGRESQL_LOGICAL_WAL_OBSERVED",
                        "POSTGRESQL_WAL_LEVEL_MISMATCH", "ENABLE_POSTGRESQL_LOGICAL_WAL", row -> equal(row, 1, "logical")),
                new SourceCondition("POSTGRESQL_PRIMARY", "POSTGRESQL_SERVER_OUT_OF_RECOVERY",
                        "POSTGRESQL_SERVER_IN_RECOVERY", "SELECT_POSTGRESQL_PRIMARY", row -> {
                            boolean recovery = row.getBoolean(2);
                            return row.wasNull() ? null : !recovery;
                        }),
                new SourceCondition("POSTGRESQL_REPLICATION_ROLE", "POSTGRESQL_REPLICATION_OR_SUPERUSER",
                        "POSTGRESQL_REPLICATION_ROLE_MISSING", "REVIEW_POSTGRESQL_REPLICATION_ROLE", row -> {
                            boolean replication = row.getBoolean(3);
                            return row.wasNull() ? null : replication;
                        }),
                new SourceCondition("POSTGRESQL_SOURCE_VERSION", "POSTGRESQL_SOURCE_MAJOR_SUPPORTED",
                        "POSTGRESQL_SOURCE_MAJOR_UNSUPPORTED", "SELECT_SUPPORTED_POSTGRESQL_SOURCE", row -> {
                            int version = row.getInt(4);
                            return row.wasNull() ? null : version >= 170000 && version < 190000;
                        }),
                new SourceCondition("POSTGRESQL_UTF8", "POSTGRESQL_UTF8_OBSERVED",
                        "POSTGRESQL_ENCODING_MISMATCH", "SELECT_POSTGRESQL_UTF8_DATABASE", row -> equal(row, 5, "UTF8"))));
    }

    private static Boolean equal(ResultSet row, int position, String expected) throws SQLException {
        String actual = row.getString(position);
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }
}
