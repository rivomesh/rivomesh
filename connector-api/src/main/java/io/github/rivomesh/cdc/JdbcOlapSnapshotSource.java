package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcSnapshotRows;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Duplicate-preserving table reads for analytical servers using the MySQL JDBC protocol. */
public final class JdbcOlapSnapshotSource extends CatalogSnapshotAdapter {
    private static final String MYSQL = "com.mysql.cj.jdbc.Driver";
    private static final Map<String, String> OPTIONS = Map.of("connectTimeout", "5000", "socketTimeout", "60000",
            "connectionTimeZone", "UTC", "tinyInt1isBit", "false");
    private final Profile profile;
    private final String driver;
    private final Map<String, String> connectionOptions;
    private final boolean versionIdentity;
    private final Predicate<String> engine;
    private final boolean protectsJournal;

    @FunctionalInterface
    public interface Profile {
        String verify(Connection connection) throws SQLException;
    }

    public JdbcOlapSnapshotSource(String product, SourceSettings settings, Profile profile, Predicate<String> engine,
                                  boolean protectsJournal) throws Exception {
        this(product, settings, profile, engine, protectsJournal, MYSQL, OPTIONS, false);
    }

    /** An older snapshot profile may use the server version as its physical identity. */
    public JdbcOlapSnapshotSource(String product, SourceSettings settings, Profile profile, Predicate<String> engine,
                                  boolean protectsJournal, String driver, Map<String, String> connectionOptions,
                                  boolean versionIdentity) throws Exception {
        super(product, settings);
        this.profile = profile;
        this.driver = driver;
        this.connectionOptions = Map.copyOf(connectionOptions);
        this.versionIdentity = versionIdentity;
        this.engine = engine;
        this.protectsJournal = protectsJournal;
        baseline = position();
    }

    private Connection connect() throws SQLException {
        var login = settings.login();
        return login.jdbc().open(driver, login.endpoint(), login.username(), login.credential(), connectionOptions);
    }

    @Override
    protected String identity() throws SQLException {
        try (var db = connect()) {
            return identity(db);
        }
    }

    private String identity(Connection db) throws SQLException {
        String version = profile.verify(db);
        if (versionIdentity) return endpointAuthority() + "/" + version;
        try (var query = db.createStatement(); var row = query.executeQuery("SELECT DATABASE()")) {
            if (!row.next()) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            String database = row.getString(1);
            return endpointAuthority() + "/" + (database == null ? "" : database);
        }
    }

    private String endpointAuthority() {
        return URI.create(settings.login().endpoint().substring(5)).getRawAuthority();
    }

    private Connection begin() throws SQLException {
        var db = connect();
        try {
            if (!baseline.equals(position(identity(db)))) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_CHANGED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override
    public List<TableSchema> discover() throws Exception {
        try (var db = begin()) {
            var tables = new ArrayList<TableSchema>();
            for (String namespace : settings.namespaces())
                tables.addAll(tables(db, namespace, settings.sourceTables().getOrDefault(namespace, List.of())));
            return List.copyOf(tables);
        }
    }

    private List<TableSchema> tables(Connection db, String namespace, List<String> selected) throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var query = db.prepareStatement("""
                SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME
                """)) {
            query.setString(1, namespace);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!engine.test(rows.getString(2)))
                        throw new IllegalStateException("CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED");
                    tables.add(describe(db, namespace, name));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && tables.size() != selected.size())
            throw new IllegalStateException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        return tables;
    }

    private TableSchema describe(Connection db, String namespace, String name) throws SQLException {
        var table = new TableSchema();
        table.id = Codec.sha256(String.join("\n", settings.clusterId(), type(), namespace, name));
        table.database = namespace;
        table.name = name;
        table.sourceEngine = type();
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT * FROM " + JdbcSnapshotRows.mysqlQualified(table) + " LIMIT 0")) {
            var metadata = rows.getMetaData();
            for (int index = 1; index <= metadata.getColumnCount(); index++)
                table.columns.add(JdbcSnapshotRows.column(metadata, index, type()));
        }
        table.validate();
        return table;
    }

    @Override
    public Snapshot snapshot(TableSchema table) throws Exception {
        var db = begin();
        try {
            var current = tables(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return JdbcSnapshotRows.mysql(db, table, baseline);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override
    public void requireSeparateDatabase(String driver, String url, String username, String password) {
        if (protectsJournal && MYSQL.equals(driver) && sameEndpoint(settings.login().endpoint(), url))
            throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
    }

    public static boolean sameEndpoint(String source, String other) {
        if (other == null || !source.startsWith("jdbc:mysql://") || !other.startsWith("jdbc:mysql://")) return false;
        URI a = URI.create(source.substring(5));
        URI b = URI.create(other.substring(5));
        return a.getHost() != null && a.getHost().equalsIgnoreCase(b.getHost())
                && (a.getPort() < 0 ? 3306 : a.getPort()) == (b.getPort() < 0 ? 3306 : b.getPort());
    }

    @Override
    public void close() {}
}
