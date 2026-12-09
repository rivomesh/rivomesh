package io.github.rivomesh;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.CatalogSnapshotAdapter;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcOlapSnapshotSource;
import io.github.rivomesh.cdc.TableSchema;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads transactional row-store snapshots over the MySQL JDBC protocol. */
public final class MysqlCatalogSnapshot extends CatalogSnapshotAdapter {
    private static final String DRIVER = "com.mysql.cj.jdbc.Driver";
    private static final Map<String, String> OPTIONS = Map.of("connectTimeout", "5000", "socketTimeout", "60000",
            "connectionTimeZone", "UTC", "tinyInt1isBit", "false");

    @FunctionalInterface
    public interface Identity {
        String read(Connection connection) throws SQLException;
    }

    public record Profile(Identity identity, boolean readOnlyTransaction, Set<String> engines) {}

    private final Profile profile;
    private final String journalNamespace;

    public MysqlCatalogSnapshot(String product, SourceSettings settings, Profile profile, String journalNamespace) throws Exception {
        super(product, settings);
        this.profile = profile;
        this.journalNamespace = journalNamespace;
        baseline = position();
    }

    public static Connection open(Login login) throws SQLException {
        return login.jdbc().open(DRIVER, login.endpoint(), login.username(), login.credential(), OPTIONS);
    }

    public static String observeIdentity(Connection db, String sql) throws SQLException {
        try (var query = db.createStatement(); var row = query.executeQuery(sql)) {
            if (!row.next()) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            String identity = row.getString(1);
            if (identity == null) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            return identity;
        }
    }

    @Override protected String identity() throws SQLException {
        try (var db = open(settings.login())) { return identity(db); }
    }

    private String identity(Connection db) throws SQLException {
        String nativeIdentity = profile.identity().read(db);
        String authority = URI.create(settings.login().endpoint().substring(5)).getRawAuthority();
        return authority + "/" + nativeIdentity;
    }

    private Connection begin() throws SQLException {
        var db = open(settings.login());
        try {
            if (!baseline.equals(position(identity(db)))) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_CHANGED");
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            db.setAutoCommit(false);
            try (var query = db.createStatement()) {
                query.execute("SET time_zone = '+00:00'");
                if (profile.readOnlyTransaction()) query.execute("START TRANSACTION READ ONLY");
            }
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public List<TableSchema> discover() throws Exception {
        var tables = new ArrayList<TableSchema>();
        try (var db = begin()) {
            for (String catalog : settings.namespaces())
                tables.addAll(tables(db, catalog, settings.sourceTables().getOrDefault(catalog, List.of())));
        }
        return List.copyOf(tables);
    }

    private List<TableSchema> tables(Connection db, String catalog, List<String> selected) throws Exception {
        var tables = new ArrayList<TableSchema>();
        try (var query = db.prepareStatement("""
                SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME
                """)) {
            query.setString(1, catalog);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    String engine = rows.getString(2);
                    if (profile.engines().stream().noneMatch(nameOfEngine -> nameOfEngine.equalsIgnoreCase(engine)))
                        throw new IllegalStateException("CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED");
                    tables.add(describe(db, catalog, name));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && tables.size() != selected.size())
            throw new IllegalStateException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        return tables;
    }

    private TableSchema describe(Connection db, String catalog, String name) throws Exception {
        String mode;
        try (var query = db.createStatement(); var row = query.executeQuery("SELECT @@SESSION.sql_mode")) {
            if (!row.next()) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            mode = row.getString(1);
        }
        var table = MysqlTableRows.describe(db, catalog, name, mode);
        table.id = tableId(catalog, name);
        return table;
    }

    private String tableId(String catalog, String name) {
        return Codec.sha256(String.join("\n", settings.clusterId(), type(), catalog, name));
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = begin();
        try {
            var current = tables(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return JdbcSnapshotRows.mysql(db, table, baseline, MysqlTableRows.readColumns(table), MysqlTableRows::jdbc);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {
        if (DRIVER.equals(driver) && settings.namespaces().contains(journalNamespace)
                && JdbcOlapSnapshotSource.sameEndpoint(settings.login().endpoint(), url))
            throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
    }

    @Override public void close() {}
}
