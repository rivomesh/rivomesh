package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.sql.Driver;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/** Runs only controller-compiled reads against the saved Gauss connection. */
public abstract class GaussRestrictedQueryProvider implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private static final int TABLES = 512;
    private static final int COLUMNS = 32;
    private static final String TABLE_FILTER = """
            c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
            AND NOT c.relisshared AND NOT c.relhasrules AND NOT c.relhassubclass
            AND NOT COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid=c.oid
                            AND (i.indexprs IS NOT NULL OR i.indpred IS NOT NULL))
            AND (n.oid>=16384 OR n.nspname='public')
            AND n.nspname !~ '^(pg_|dbe_)'
            AND n.nspname NOT IN ('information_schema','sys','blockchain','cstore','sqladvisor','snapshot')
            AND n.nspname ~ '^[a-z_][a-z0-9_]{0,62}$' AND c.relname ~ '^[a-z_][a-z0-9_]{0,62}$'
            """;
    private static final String COLUMN_FILTER = """
            a.attnum>0 AND NOT a.attisdropped AND a.attname ~ '^[a-z_][a-z0-9_]{0,62}$'
            AND a.atttypid IN (16,20,21,23,25,1042,1043,3969)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef g WHERE g.adrelid=a.attrelid
                            AND g.adnum=a.attnum AND g.adgencol::pg_catalog.text<>'')
            AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
            AND pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT')
            """;
    private static final String FROM_CATALOG = """
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid
            JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
            WHERE
            """ + TABLE_FILTER + " AND " + COLUMN_FILTER;

    protected abstract Driver driver();
    @Override public boolean supportsSavedQueries() { return true; }

    @Override public List<String> queryDatabases(Connection connection) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        return PgWorkspaceCatalog.readableDatabases(connection);
    }

    @Override public List<String> querySchemas(Connection connection) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        try (var statement = connection.prepareStatement("SELECT DISTINCT n.nspname " + FROM_CATALOG
                + " ORDER BY n.nspname LIMIT " + TABLES)) {
            statement.setQueryTimeout(3);
            var schemas = new ArrayList<String>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) schemas.add(rows.getString(1));
            }
            return List.copyOf(schemas);
        } finally {
            connection.rollback();
        }
    }

    @Override public boolean supportsPgSelect() { return true; }

    @Override public boolean secureAdditional(Connection connection, StatementUse statements, Select select,
                                               boolean savedCredential) throws SQLException {
        return lockChecked(connection, statements, select);
    }

    @Override public Dialect dialect() { return this; }
    @Override public boolean supportsIndependentProfile() { return false; }
    @Override public boolean queryTimedOut(SQLException failure) { return "57014".equals(failure.getSQLState()); }

    @Override public Address address(String jdbcUrl) {
        if (jdbcUrl == null || !jdbcUrl.startsWith("jdbc:postgresql://")) throw unsupported();
        URI endpoint = URI.create(jdbcUrl.substring("jdbc:".length()));
        String path = endpoint.getRawPath();
        if (endpoint.getRawAuthority() == null || endpoint.getRawFragment() != null
                || path == null || !path.matches("/[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}")) throw unsupported();
        // Keep the complete JDBC failover order. The SPI carries the final port separately.
        String[] peers = endpoint.getRawAuthority().split(",", -1);
        var hosts = new StringBuilder();
        int port = 5432;
        for (String peer : peers) {
            if (!peer.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}(:[1-9][0-9]{0,4})?")) throw unsupported();
            URI node = URI.create("postgresql://" + peer);
            if (node.getHost() == null || node.getPort() > 65535) throw unsupported();
            if (!hosts.isEmpty()) hosts.append(':').append(port).append(',');
            hosts.append(node.getHost().toLowerCase(Locale.ROOT));
            port = node.getPort() < 0 ? 5432 : node.getPort();
        }
        String transport = "prefer";
        String query = endpoint.getRawQuery();
        if (query != null) {
            var seen = new java.util.HashSet<String>();
            for (String option : query.split("&", -1)) {
                int separator = option.indexOf('=');
                if (separator <= 0) throw unsupported();
                String key = option.substring(0, separator);
                String value = option.substring(separator + 1);
                if (!seen.add(key)) throw unsupported();
                switch (key) {
                    case "sslmode" -> {
                        if (!Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full").contains(value))
                            throw unsupported();
                        transport = value;
                    }
                    // Rebuild the connection from vetted fields only. Queries qualify every table
                    // and prepare() pins search_path, so the saved default schema is never applied.
                    case "currentSchema" -> {
                        if (!value.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) throw unsupported();
                    }
                    case "autoBalance", "allowEncodingChanges" -> {
                        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) throw unsupported();
                    }
                    case "characterEncoding" -> {
                        if (!"utf8".equalsIgnoreCase(value) && !"utf-8".equalsIgnoreCase(value)) throw unsupported();
                    }
                    // Accept wizard tuning options, but open() enforces the workspace's own limits.
                    case "prepareThreshold", "connectTimeout", "socketTimeout", "loginTimeout" -> {
                        if (!value.matches("[0-9]{1,9}")) throw unsupported();
                    }
                    default -> throw unsupported();
                }
            }
        }
        return new Address(hosts.toString(), port, path.substring(1), transport);
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        var settings = new Properties();
        settings.setProperty("user", endpoint.login());
        settings.setProperty("password", endpoint.credential());
        settings.setProperty("sslmode", endpoint.sslMode());
        if (endpoint.rootCertificatePath() != null) settings.setProperty("sslrootcert", endpoint.rootCertificatePath());
        settings.setProperty("ApplicationName", endpoint.application());
        settings.setProperty("connectTimeout", "3");
        settings.setProperty("socketTimeout", Integer.toString(RestrictedJdbcQueryProvider.queryTimeoutSeconds() + 1));
        settings.setProperty("loginTimeout", "3");
        return driver().connect("jdbc:postgresql://" + endpoint.host() + ":" + endpoint.port() + "/" + endpoint.database(), settings);
    }

    @Override public List<QueryTable> queryTables(Connection connection, String businessSchema) throws SQLException {
        prepare(connection, statement -> statement.setQueryTimeout(3));
        String scope = businessSchema == null ? "" : " AND n.nspname=?";
        String sql = "SELECT n.nspname,c.relname,a.attname,a.atttypid " + FROM_CATALOG + scope
                + " ORDER BY n.nspname,c.relname,a.attnum LIMIT " + TABLES * COLUMNS;
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(3);
            if (businessSchema != null) statement.setString(1, businessSchema);
            try (var rows = statement.executeQuery()) {
                var tables = new ArrayList<QueryTable>();
                String schema = null, table = null;
                List<Column> columns = List.of();
                while (rows.next()) {
                    String nextSchema = rows.getString(1), nextTable = rows.getString(2);
                    if (!nextSchema.equals(schema) || !nextTable.equals(table)) {
                        if (schema != null) tables.add(new QueryTable(schema, table, List.copyOf(columns)));
                        if (tables.size() == TABLES) return List.copyOf(tables);
                        schema = nextSchema;
                        table = nextTable;
                        columns = new ArrayList<>();
                    }
                    if (columns.size() < COLUMNS) columns.add(column(rows.getString(3), rows.getInt(4)));
                }
                if (schema != null) tables.add(new QueryTable(schema, table, List.copyOf(columns)));
                return List.copyOf(tables);
            }
        } finally {
            connection.rollback();
        }
    }

    @Override public String compile(Select select) {
        String projection = select.columns().stream().map(column -> {
            String name = "q." + quote(column.name());
            if (column.redacted()) return "NULL::pg_catalog.text";
            String text = name + "::pg_catalog.text";
            return column.type() == Type.TEXT ? "pg_catalog.left(" + text + "," + (select.textCodePoints() + 1) + ")" : text;
        }).collect(Collectors.joining(", "));
        String filters = select.predicates().stream().map(column -> {
            String type = switch (column.type()) {
                case BOOLEAN -> "bool";
                case INTEGER -> "int4";
                case BIGINT -> "int8";
                case TEXT -> "text";
            };
            String value = "q." + quote(column.name()) + "::pg_catalog." + type;
            if (column.type() == Type.TEXT) value += " COLLATE pg_catalog.\"C\"";
            return value + " OPERATOR(pg_catalog.=) ?::pg_catalog." + type;
        }).collect(Collectors.joining(" AND "));
        return "SELECT " + projection + " FROM ONLY " + qualified(select) + " q"
                + (filters.isEmpty() ? "" : " WHERE " + filters) + " LIMIT ?";
    }

    @Override public boolean secure(Connection connection, StatementUse statements, String database, String login,
                                     Select select) throws SQLException {
        prepare(connection, statements);
        try (var statement = connection.prepareStatement("""
                SELECT pg_catalog.current_database(),session_user,current_user,
                       pg_catalog.current_setting('transaction_read_only')
                """)) {
            statements.use(statement);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !database.equals(rows.getString(1)) || !login.equals(rows.getString(2))
                        || !login.equals(rows.getString(3)) || !"on".equals(rows.getString(4))) return false;
            }
        }
        return lockChecked(connection, statements, select);
    }

    private static boolean lockChecked(Connection connection, StatementUse statements, Select select) throws SQLException {
        if (!matches(connection, statements, select)) return false;
        execute(connection, statements, "LOCK TABLE ONLY " + qualified(select) + " IN ACCESS SHARE MODE NOWAIT");
        return matches(connection, statements, select);
    }

    private static boolean matches(Connection connection, StatementUse statements, Select select) throws SQLException {
        var expected = new java.util.HashMap<String, Type>();
        for (Column column : select.columns()) expected.put(column.name(), column.type());
        for (Column column : select.predicates()) expected.put(column.name(), column.type());
        try (var statement = connection.prepareStatement("SELECT a.attname,a.atttypid " + FROM_CATALOG
                + " AND n.nspname=? AND c.relname=?")) {
            statement.setString(1, select.schema());
            statement.setString(2, select.table());
            statements.use(statement);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var column = column(rows.getString(1), rows.getInt(2));
                    expected.remove(column.name(), column.type());
                }
            }
        }
        return expected.isEmpty();
    }

    private static Column column(String name, int oid) {
        Type type = switch (oid) {
            case 16 -> Type.BOOLEAN;
            case 20 -> Type.BIGINT;
            case 21, 23 -> Type.INTEGER;
            case 25, 1042, 1043, 3969 -> Type.TEXT;
            default -> throw new IllegalArgumentException("Unsupported Gauss query column");
        };
        return new Column(name, type, false);
    }

    private static void prepare(Connection connection, StatementUse statements) throws SQLException {
        connection.setAutoCommit(false);
        execute(connection, statements, "SET TRANSACTION READ ONLY");
        execute(connection, statements, "SET LOCAL search_path TO pg_catalog");
        execute(connection, statements, "SET LOCAL statement_timeout TO '" + RestrictedJdbcQueryProvider.queryTimeoutSeconds() + "s'");
    }

    private static void execute(Connection connection, StatementUse statements, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statements.use(statement);
            statement.execute();
        }
    }

    private static String qualified(Select select) { return quote(select.schema()) + "." + quote(select.table()); }
    private static String quote(String identifier) { return "\"" + identifier.replace("\"", "\"\"") + "\""; }
}
