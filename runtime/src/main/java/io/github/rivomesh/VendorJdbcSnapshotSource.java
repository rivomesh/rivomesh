package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.DmProfile;
import io.github.rivomesh.cdc.KingbaseProfile;
import io.github.rivomesh.cdc.Gbase8cProfile;
import io.github.rivomesh.cdc.Gbase8sProfile;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Native single-instance, per-table consistent full loads. */
final class VendorJdbcSnapshotSource implements SourceAdapter {
    private static final String POSTGRES_TABLES = """
            SELECT c.relname,c.oid::text,c.relkind='r' AND c.relpersistence='p' AND %s
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname=? AND c.relkind IN ('r','p','f','m') ORDER BY c.relname
            """;
    private static final String DM_TABLES = """
            SELECT t.TABLE_NAME,o.OBJECT_ID,CASE WHEN t.TEMPORARY='N' AND t.PARTITIONED='NO' THEN 1 ELSE 0 END
            FROM ALL_TABLES t JOIN ALL_OBJECTS o ON o.OWNER=t.OWNER AND o.OBJECT_NAME=t.TABLE_NAME
            WHERE t.OWNER=? AND o.OBJECT_TYPE='TABLE' ORDER BY t.TABLE_NAME
            """;

    private static final String HANA_TABLES = """
            SELECT TABLE_NAME, TABLE_OID,
                   CASE WHEN IS_TEMPORARY = 'FALSE' AND IS_USER_DEFINED_TYPE = 'FALSE'
                        AND IS_SYSTEM_TABLE = 'FALSE' AND TABLE_TYPE IN ('ROW', 'COLUMN') THEN 1 ELSE 0 END
            FROM SYS.TABLES WHERE SCHEMA_NAME = ? ORDER BY TABLE_NAME
            """;

    private final PipelineConfig config;
    private final TargetProduct product;
    private final SourcePosition baseline;

    static boolean supports(String type) { return Set.of("KINGBASE", "DM", "GBASE_8C", "GBASE_8S", "GREENPLUM", "CLOUDBERRY", "SAP_HANA").contains(type); }

    static void validate(PipelineConfig config) {
        var source = config.source;
        String type = config.effectiveSourceType();
        if (source.jdbc == null || source.jdbc.url == null || source.database == null || source.database.isBlank()
                || source.username == null || source.username.isBlank() || source.clusterId == null
                || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException(type + "_SOURCE_CONFIGURATION_INVALID");
        PipelineConfig.url(TargetProduct.valueOf(type), source.jdbc.url);
        if (!config.onlySnapshots()) throw new IllegalArgumentException(type + "_SOURCE_SNAPSHOT_ONLY");
        if ("SAP_HANA".equals(type) && config.targets.stream().anyMatch(target -> target.product != TargetProduct.POSTGRESQL
                || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("SAP_HANA_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }

    VendorJdbcSnapshotSource(PipelineConfig config) throws SQLException {
        this.config = config;
        product = TargetProduct.valueOf(config.effectiveSourceType());
        try (var db = open(config.source.jdbc.url, config.source.username, config.source.password)) {
            check(db);
            baseline = identity(db);
            if (!config.source.database.equals(baseline.getPayload().get("database")))
                throw new IllegalStateException(type() + "_SOURCE_DATABASE_CHANGED");
        }
    }

    private boolean postgresCatalog() { return product == TargetProduct.KINGBASE || product == TargetProduct.GBASE_8C || product.mppPostgres(); }

    private void check(Connection db) throws SQLException {
        switch (product) {
            case KINGBASE -> KingbaseProfile.check(db);
            case GBASE_8C -> Gbase8cProfile.check(db);
            case GBASE_8S -> Gbase8sProfile.check(db, config.source.database);
            case DM -> DmProfile.check(db);
            case GREENPLUM, CLOUDBERRY, SAP_HANA -> io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(db, product);
            default -> throw new IllegalStateException("SOURCE_ADAPTER_UNAVAILABLE");
        }
    }

    private Connection open(String url, String user, String password) throws SQLException {
        return JdbcConnections.open(PipelineConfig.driver(product), url, user, password,
                product == TargetProduct.GBASE_8S ? Map.of("DELIMIDENT", "Y", "IFX_SOC_TIMEOUT", "30000")
                        : product.mppPostgres() ? Map.of("connectTimeout", "5", "socketTimeout", "60")
                        : product == TargetProduct.SAP_HANA ? Map.of("connectTimeout", "5000", "communicationTimeout", "60000") : Map.of());
    }

    private SourcePosition identity(Connection db) throws SQLException {
        Map<String, String> payload;
        if (product.mppPostgres()) {
            try (var query = db.createStatement(); var row = query.executeQuery("""
                    SELECT datname, oid::text FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()
                    """)) {
                if (!row.next()) throw new IllegalStateException(type() + "_SOURCE_IDENTITY_UNAVAILABLE");
                String address = db.getMetaData().getURL().split("[?]", 2)[0];
                payload = Map.of("database", row.getString(1), "oid", row.getString(2),
                        "system", Codec.sha256(address), "mode", "snapshot");
            }
        } else if (product == TargetProduct.SAP_HANA) {
            try (var query = db.createStatement()) {
                query.setQueryTimeout(5);
                try (var row = query.executeQuery("SELECT DATABASE_NAME, SYSTEM_ID FROM SYS.M_DATABASE")) {
                    if (!row.next()) throw new IllegalStateException("SAP_HANA_SOURCE_IDENTITY_UNAVAILABLE");
                    String name = row.getString(1);
                    String system = row.getString(2);
                    if (name == null || name.isBlank() || system == null || system.isBlank() || row.next())
                        throw new IllegalStateException("SAP_HANA_SOURCE_IDENTITY_UNAVAILABLE");
                    payload = Map.of("database", name, "system",
                            Codec.sha256(config.source.jdbc.url + "\n" + system), "mode", "snapshot");
                }
            }
        } else if (postgresCatalog()) {
            var identity = GaussDbSnapshotSource.identify(db);
            payload = Map.of("database", db.getCatalog(), "oid", identity.databaseOid(), "system", identity.system(),
                    "timeline", identity.timeline(), "mode", "snapshot");
        } else if (product == TargetProduct.GBASE_8S) {
            try (var query = db.createStatement(); var row = query.executeQuery("""
                    SELECT TRIM(name), owner, created, partnum FROM sysmaster.sysdatabases
                    WHERE name=DBINFO('dbname')
                    """)) {
                if (!row.next()) throw new IllegalStateException("GBASE8S_SOURCE_IDENTITY_UNAVAILABLE");
                payload = Map.of("database", row.getString(1), "system",
                        Codec.sha256(config.source.jdbc.url + "/" + row.getString(2) + "/" + row.getString(3)
                                + "/" + row.getString(4)), "mode", "snapshot");
            }
        } else {
            try (var query = db.createStatement()) {
                query.setQueryTimeout(5);
                try (var row = query.executeQuery("SELECT SYS_CONTEXT('USERENV','DB_NAME'), DB_MAGIC FROM V$RLOG")) {
                    if (!row.next()) throw new IllegalStateException("DM_SOURCE_IDENTITY_UNAVAILABLE");
                    String name = row.getString(1);
                    long magic = row.getLong(2);
                    if (name == null || row.wasNull() || magic == 0 || row.next())
                        throw new IllegalStateException("DM_SOURCE_IDENTITY_UNAVAILABLE");
                    payload = Map.of("database", name, "system", Long.toString(magic), "mode", "snapshot");
                }
            }
        }
        return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), config.source.clusterId, payload);
    }

    private Connection begin() throws SQLException {
        var db = open(config.source.jdbc.url, config.source.username, config.source.password);
        try {
            check(db);
            db.setTransactionIsolation(postgresCatalog() ? Connection.TRANSACTION_REPEATABLE_READ : Connection.TRANSACTION_SERIALIZABLE);
            db.setAutoCommit(false);
            if (postgresCatalog()) try (var statement = db.createStatement()) {
                statement.execute("SET TRANSACTION READ ONLY");
                PostgresqlCdcSource.configureSnapshot(statement);
            } else if (product == TargetProduct.SAP_HANA) try (var statement = db.createStatement()) {
                statement.execute("SET TRANSACTION READ ONLY");
            }
            if (!baseline.equals(identity(db))) throw new IllegalStateException(type() + "_SOURCE_IDENTITY_CHANGED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public String type() { return product.name(); }

    @Override public List<TableSchema> discover() throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var db = begin()) {
            for (String schema : config.databases)
                tables.addAll(tables(db, schema, config.sourceTables.getOrDefault(schema, List.of())));
        }
        return List.copyOf(tables);
    }

    private List<TableSchema> tables(Connection db, String schema, List<String> selected) throws SQLException {
        if (product == TargetProduct.GBASE_8S && !schema.equalsIgnoreCase(db.getMetaData().getUserName()))
            throw new IllegalStateException("GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED");
        var tables = new ArrayList<TableSchema>();
        String query = postgresCatalog() ? POSTGRES_TABLES.formatted(product == TargetProduct.GBASE_8C
                ? "c.parttype='n' AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)"
                : product.mppPostgres() ? """
                   NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid OR i.inhparent = c.oid)
                   """ + (product == TargetProduct.GREENPLUM
                        ? " AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_exttable e WHERE e.reloid = c.oid)"
                        : " AND NOT c.relispartition")
                : "NOT c.relispartition") : product == TargetProduct.GBASE_8S ? """
                SELECT TRIM(tabname),tabid,CASE WHEN tabtype='T' THEN 1 ELSE 0 END
                FROM systables WHERE owner=? AND tabid>=1000 AND tabtype='T' ORDER BY tabname
                """ : product == TargetProduct.SAP_HANA ? HANA_TABLES : DM_TABLES;
        try (var statement = db.prepareStatement(query)) {
            statement.setQueryTimeout(15);
            statement.setString(1, schema);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!rows.getBoolean(3)) throw new IllegalStateException(type() + "_SOURCE_TABLE_PROFILE_UNSUPPORTED");
                    String id = Codec.sha256(String.join("\n", config.source.clusterId, baseline.getPayload().get("system"),
                            schema, name, rows.getString(2)));
                    tables.add(postgresCatalog() && !product.mppPostgres() ? OpenGaussCdcSource.describeTable(db, schema, name, rows.getString(2), type(), id)
                            : describeJdbc(db, schema, name, id));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && selected.size() != tables.size())
            throw new IllegalStateException(type() + "_SOURCE_TABLE_SCOPE_UNAVAILABLE");
        return tables;
    }

    private TableSchema describeJdbc(Connection db, String schema, String name, String id) throws SQLException {
        var table = new TableSchema();
        table.sourceEngine = type();
        table.database = schema;
        table.name = name;
        table.id = id;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(15);
            try (var result = query.executeQuery("SELECT * FROM " + JdbcSnapshotRows.qualified(table) + " WHERE 1=0")) {
                var metadata = result.getMetaData();
                for (int index = 1; index <= metadata.getColumnCount(); index++)
                    table.columns.add(JdbcSnapshotRows.column(metadata, index, type()));
            }
        }
        var keys = new TreeMap<Integer, String>();
        try (var rows = db.getMetaData().getPrimaryKeys(null, schema, name)) {
            while (rows.next()) keys.put(rows.getInt("KEY_SEQ"), rows.getString("COLUMN_NAME"));
        }
        table.primaryKey.addAll(keys.values());
        if (product.mppPostgres() || product == TargetProduct.SAP_HANA)
            table.columns.stream().filter(column -> table.primaryKey.contains(column.name)).forEach(column -> column.nullable = false);
        table.validate();
        return table;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = begin();
        try {
            var current = tables(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return postgresCatalog() ? PostgresqlCdcSource.snapshotRows(db, table, baseline, true)
                    : JdbcSnapshotRows.open(db, table, baseline);
        } catch (Exception failure) {
            try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws SQLException { try (var db = begin()) { return baseline; } }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) { return baseline.equals(captured) && baseline.equals(required); }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        var observed = position();
        if (captured != null && !observed.equals(captured) || dependencies.stream().anyMatch(p -> !observed.equals(p)))
            throw new IllegalStateException(type() + "_SOURCE_POSITION_CHANGED");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!PipelineConfig.driver(product).equals(driver)) return;
        try (var db = open(url, user, password)) {
            if (product == TargetProduct.GBASE_8S && !Gbase8sProfile.product(db)) return;
            if (product.mppPostgres()) {
                try {
                    io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(db, product);
                } catch (IllegalStateException differentProduct) {
                    if ("CONNECTION_PROFILE_MISMATCH".equals(differentProduct.getMessage())) return;
                    throw differentProduct;
                }
            }
            if (baseline.equals(identity(db))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}
