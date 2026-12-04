package io.github.rivomesh;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MysqlVariantProfile;
import io.github.rivomesh.cdc.OceanBaseProfile;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.JdbcOlapSnapshotSource;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;

/** Legacy JDBC snapshots and the host binding for catalog snapshot providers. */
final class CatalogSnapshotSource implements SourceAdapter {
    private static final Set<String> PRODUCTS = Set.of("POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "DORIS", "CLICKHOUSE", "GBASE_8A", "STARROCKS");
    private static final Set<String> SYSTEM_DATABASES = Set.of("mysql", "sys", "performance_schema", "information_schema", "system", "__internal_schema");

    private final PipelineConfig config;
    private final TargetProduct product;
    private final SourcePosition baseline;
    private static final Set<String> MODULE_SOURCES = Set.of("CLICKHOUSE", "DORIS", "STARROCKS");
    private static final Map<String, CatalogSnapshotProvider> PROVIDERS = ServiceLoader.load(CatalogSnapshotProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(CatalogSnapshotProvider::product, provider -> provider));

    static SourceAdapter openSnapshot(PipelineConfig config) throws Exception {
        String type = config.effectiveSourceType();
        if (!MODULE_SOURCES.contains(type)) return new CatalogSnapshotSource(config);
        var provider = requireProvider(type);
        var source = config.source;
        var settings = new SourceSettings(NativeSnapshots.login(source.jdbc.url, source.username, source.password),
                source.clusterId, source.expectedVersion, config.databases, config.sourceTables);
        var adapter = provider.open(settings, config.journal.namespace);
        if (adapter == null || !type.equals(adapter.type()) || !adapter.hasRelationalSnapshot()) {
            try (adapter) { throw new IllegalStateException("CATALOG_SOURCE_ADAPTER_INVALID"); }
        }
        return adapter;
    }

    static CatalogSnapshotProvider.Target snapshotTarget(String product) {
        if (!(requireProvider(product) instanceof CatalogSnapshotProvider.Target provider))
            throw new IllegalStateException("CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED");
        return provider;
    }

    private static CatalogSnapshotProvider requireProvider(String product) {
        var provider = PROVIDERS.get(product);
        if (provider == null) throw new IllegalStateException("CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    static boolean supports(String type) { return PRODUCTS.contains(type); }

    static void validate(PipelineConfig config) {
        var source = config.source;
        var product = TargetProduct.valueOf(config.effectiveSourceType());
        if (source.jdbc == null || source.jdbc.url == null || source.username == null || source.username.isBlank()
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        if (product == TargetProduct.CLICKHOUSE) {
            URI address = URI.create(source.jdbc.url);
            if (!Set.of("http", "https").contains(address.getScheme()) || address.getHost() == null
                    || address.getUserInfo() != null || address.getRawQuery() != null || address.getRawFragment() != null
                    || !Set.of("", "/").contains(address.getRawPath()))
                throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        } else PipelineConfig.url(product, source.jdbc.url);
        if (!config.onlySnapshots() && product != TargetProduct.PERCONA_SERVER)
            throw new IllegalArgumentException("CATALOG_SOURCE_SNAPSHOT_ONLY");
        if (config.databases.stream().anyMatch(db -> SYSTEM_DATABASES.contains(db.toLowerCase(java.util.Locale.ROOT))
                || product == TargetProduct.OCEANBASE && "oceanbase".equalsIgnoreCase(db)
                || product == TargetProduct.GBASE_8A && "gbase".equalsIgnoreCase(db)))
            throw new IllegalArgumentException("CATALOG_SOURCE_SCOPE_UNAVAILABLE");
        if ((product.materialized() || product == TargetProduct.STARROCKS) && config.targets.stream().anyMatch(target -> target != null && target.product != null && (target.product.materialized() || target.product.messaging())))
            throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
    }

    private CatalogSnapshotSource(PipelineConfig config) throws Exception {
        this.config = config;
        product = TargetProduct.valueOf(config.effectiveSourceType());
        try (var connection = open(config)) {
            baseline = jdbcPosition(connection);
        }
    }

    static Connection open(PipelineConfig config) throws SQLException {
        var source = config.source;
        var product = TargetProduct.valueOf(config.effectiveSourceType());
        return JdbcConnections.open(PipelineConfig.driver(product), source.jdbc.url, source.username, source.password,
                product == TargetProduct.GBASE_8A ? Map.of("connectTimeout", "5000", "socketTimeout", "60000")
                        : Map.of("connectTimeout", "5000", "socketTimeout", "60000", "connectionTimeZone", "UTC", "tinyInt1isBit", "false"));
    }

    private SourcePosition jdbcPosition(Connection db) throws SQLException {
        String tenant = product == TargetProduct.OCEANBASE ? OceanBaseProfile.check(db).get("tenantId") : "";
        if (product == TargetProduct.GBASE_8A) {
            if (!"GBase".equals(db.getMetaData().getDatabaseProductName()))
                throw new IllegalStateException("GBASE8A_VERSION_UNSUPPORTED");
        } else if (product != TargetProduct.OCEANBASE) MysqlVariantProfile.verify(db, product);
        String identitySql = switch (product) {
            case POLARDB, PERCONA_SERVER, OCEANBASE -> "SELECT @@server_uuid";
            case MARIADB -> "SELECT CONCAT(@@hostname, '/', @@server_id, '/', @@port)";
            case TIDB -> "SELECT CONCAT(@@hostname, '/', @@port)";
            case GBASE_8A -> "SELECT VERSION()";
            default -> throw new IllegalArgumentException("CATALOG_SOURCE_CONFIGURATION_INVALID");
        };
        try (var query = db.createStatement(); var row = query.executeQuery(identitySql)) {
            if (!row.next()) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            String identity = row.getString(1);
            if (identity == null)
                throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
            if (product == TargetProduct.GBASE_8A && !identity.matches("9\\.5\\.3\\.28\\.12[0-9a-f]{10}"))
                throw new IllegalStateException("GBASE8A_VERSION_UNSUPPORTED");
            var endpoint = URI.create(config.source.jdbc.url.substring(5));
            String scope = endpoint.getRawAuthority() + "/" + (identity == null ? "" : identity);
            return position(tenant.isEmpty() ? scope : scope + "/" + tenant);
        }
    }

    private SourcePosition position(String identity) {
        return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), config.source.clusterId,
                Map.of("identity", Codec.sha256(identity), "mode", "snapshot"));
    }

    private Connection begin() throws SQLException {
        var db = open(config);
        try {
            if (!baseline.equals(jdbcPosition(db))) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_CHANGED");
            if (transactionalRead()) {
                db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                db.setAutoCommit(false);
                try (var query = db.createStatement()) {
                    query.execute("SET time_zone = '+00:00'");
                    if (product != TargetProduct.TIDB) query.execute("START TRANSACTION READ ONLY");
                }
            }
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private boolean transactionalRead() {
        return product != TargetProduct.GBASE_8A;
    }

    @Override public String type() { return product.name(); }

    @Override public List<TableSchema> discover() throws Exception {
        var tables = new ArrayList<TableSchema>();
        try (var db = begin()) {
            for (String catalog : config.databases)
                tables.addAll(tables(db, catalog, config.sourceTables.getOrDefault(catalog, List.of())));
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
                    boolean supported = switch (product) {
                        case GBASE_8A -> "EXPRESS".equalsIgnoreCase(engine);
                        case OCEANBASE -> "InnoDB".equalsIgnoreCase(engine) || "OceanBase".equalsIgnoreCase(engine);
                        default -> "InnoDB".equalsIgnoreCase(engine);
                    };
                    if (!supported)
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
        if (transactionalRead()) {
            String mode;
            try (var query = db.createStatement(); var row = query.executeQuery("SELECT @@SESSION.sql_mode")) {
                if (!row.next()) throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_UNAVAILABLE");
                mode = row.getString(1);
            }
            var table = MysqlCdcSource.describe(db, catalog, name, mode);
            table.id = tableId(catalog, name);
            return table;
        }
        var table = new TableSchema();
        table.id = tableId(catalog, name);
        table.database = catalog;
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

    private String tableId(String catalog, String name) {
        return Codec.sha256(String.join("\n", config.source.clusterId, type(), catalog, name));
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = begin();
        try {
            var current = tables(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return transactionalRead() ? JdbcSnapshotRows.mysql(db, table, baseline,
                    MysqlCdcSource.readColumns(table), MysqlCdcSource::jdbc)
                    : JdbcSnapshotRows.mysql(db, table, baseline);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var db = open(config)) { return jdbcPosition(db); }
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        var observed = position();
        if (!baseline.equals(observed) || captured != null && !observed.equals(captured)
                || dependencies.stream().anyMatch(position -> !observed.equals(position)))
            throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_CHANGED");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {
        if ("com.mysql.cj.jdbc.Driver".equals(driver) && config.databases.contains(config.journal.namespace)
                && !product.materialized() && sameMysqlEndpoint(config.source.jdbc.url, url))
            throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
    }

    static boolean sameMysqlEndpoint(String source, String other) {
        return JdbcOlapSnapshotSource.sameEndpoint(source, other);
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("CATALOG_SOURCE_SNAPSHOT_ONLY");
    }

    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}
