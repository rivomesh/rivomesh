package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** A single CDC-enabled database with explicitly enrolled tables and a dedicated snapshot fence. */
final class SqlServerCdcSource implements SourceAdapter {
    private static final String TYPE = "SQLSERVER";
    private static final String ZERO = "00000000000000000000";
    private static final HexFormat HEX = HexFormat.of();
    private static final String GUID = "SELECT CONVERT(varchar(36),database_guid) FROM sys.database_recovery_status WHERE database_id=DB_ID()";
    private final PipelineConfig config;
    private final Config.SqlServerSource settings;
    private final String generation;
    private volatile Catalog catalog;

    private record Capture(String table, String name, int sourceId, int captureId, String created, TableSchema schema) {
        String changes() { return "cdc." + q(name + "_CT"); }
        String columns() { return String.join(",", schema.columns.stream().map(c -> q(c.name)).toList()); }
        FlowPermissionReview.SqlServerCaptureScope permissionScope() {
            return new FlowPermissionReview.SqlServerCaptureScope(schema, name, sourceId, captureId);
        }
    }
    private record Catalog(String authority, Capture fence, List<Capture> tables) {}
    record Row(String tableId, int command, String sequence, int operation, List<Cell> values) {}
    private record Window(String high, SourceTransaction transaction) {}

    SqlServerCdcSource(PipelineConfig config, String generation) {
        this.config = config;
        this.settings = config.source.sqlserver;
        this.generation = generation;
    }

    static void validate(PipelineConfig config) {
        Config.Source source = config.source;
        var options = source.sqlserver;
        require(options != null && options.url != null && options.url.startsWith("jdbc:sqlserver://")
                && source.username != null && !source.username.isBlank() && identifier(source.database)
                && source.clusterId != null && source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"), "SQLSERVER_SOURCE_CONFIGURATION_INVALID");
        require("SINGLE".equals(source.topology) && source.nodes.isEmpty(), "SQLSERVER_SINGLE_SOURCE_REQUIRED");
        require(source.healthCheckMillis >= 100 && config.maxTransactionRows > 0 && config.maxTransactionRows <= 1_000_000
                && options.snapshotTimeoutMillis >= 1000 && options.snapshotTimeoutMillis <= 300000,
                "SQLSERVER_SOURCE_LIMIT_INVALID");
        require(tableName(options.fenceTable) && options.tables != null && !options.tables.isEmpty()
                && options.tables.size() <= 200 && options.tables.stream().allMatch(SqlServerCdcSource::tableName),
                "SQLSERVER_SOURCE_TABLE_LIST_INVALID");
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        names.add(options.fenceTable);
        for (String name : options.tables)
            require(names.add(name), "SQLSERVER_SOURCE_DUPLICATE_TABLE");
        Set<String> mapped = new TreeSet<>();
        for (String name : options.tables) mapped.add(name.split("\\.")[0]);
        require(mapped.equals(new TreeSet<>(config.databases)), "SQLSERVER_SOURCE_SCHEMA_MAPPING_INVALID");
        require(source.expectedVersion == null || source.expectedVersion.matches("(?:14|15|16|17)(?:\\.[0-9]+){0,3}"),
                "SQLSERVER_EXPECTED_VERSION_INVALID");
        if (options.startLsn != null || options.startDatabaseGuid != null) {
            require(options.startLsn != null && options.startDatabaseGuid != null
                            && options.startDatabaseGuid.matches("(?i)[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"),
                    "SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED");
            options.startLsn = validLsn(options.startLsn.replaceFirst("(?i)^0x", "").toLowerCase(Locale.ROOT));
            options.startDatabaseGuid = options.startDatabaseGuid.toLowerCase(Locale.ROOT);
        }
    }

    private static boolean identifier(String value) {
        return value != null && value.matches("[A-Za-z_][A-Za-z0-9_]{0,127}");
    }

    private static boolean tableName(String name) {
        return name != null && name.matches("[A-Za-z_][A-Za-z0-9_]{0,127}\\.[A-Za-z_][A-Za-z0-9_]{0,127}")
                && !name.regionMatches(true, 0, "cdc.", 0, 4);
    }

    private static String q(String name) { return "[" + name.replace("]", "]]") + "]"; }
    private static String fq(String name) { return String.join(".", Arrays.stream(name.split("\\.")).map(SqlServerCdcSource::q).toList()); }
    private static void require(boolean condition, String code) {
        if (!condition) throw new IllegalStateException(code);
    }

    private Connection connect() throws SQLException {
        return JdbcConnections.open(SqlServerSinkProfile.DRIVER, settings.url, config.source.username, config.source.password);
    }

    private String databaseAuthority(Connection connection) throws SQLException {
        Map<String,String> actual = SqlServerSinkProfile.check(connection);
        String expected = config.source.expectedVersion;
        String version = actual.get("version");
        require(expected == null || version.equals(expected) || version.startsWith(expected + "."), "SQLSERVER_SOURCE_VERSION_MISMATCH");
        require(config.source.database.equals(actual.get("database")), "SQLSERVER_SOURCE_DATABASE_MISMATCH");
        require("1".equals(scalar(connection, """
                SELECT CASE WHEN is_cdc_enabled=1 AND snapshot_isolation_state=1 THEN 1 ELSE 0 END
                FROM sys.databases WHERE database_id=DB_ID()
                """)), "SQLSERVER_CDC_AND_SNAPSHOT_ISOLATION_REQUIRED");
        String guid = scalar(connection, GUID);
        require(guid != null && guid.matches("[A-Fa-f0-9-]{36}"), "SQLSERVER_DATABASE_GUID_UNAVAILABLE");
        require(settings.startDatabaseGuid == null || settings.startDatabaseGuid.equalsIgnoreCase(guid),
                "SQLSERVER_HISTORICAL_START_DATABASE_CHANGED");
        return guid.toLowerCase(Locale.ROOT);
    }

    private Catalog inspect(Connection connection) throws SQLException {
        String database = databaseAuthority(connection);
        Capture fence = capture(connection, settings.fenceTable, true);
        List<Capture> business = new ArrayList<>();
        for (String table : new TreeSet<>(settings.tables)) business.add(capture(connection, table, false));
        List<String> identity = new ArrayList<>(List.of(database, config.source.clusterId, generation));
        for (Capture item : all(fence, business))
            identity.add(item.table + ":" + item.sourceId + ":" + item.captureId + ":" + item.created + ":" + item.name + ":" + Codec.encode(item.schema));
        return new Catalog(Codec.sha256(String.join("\n", identity)), fence, List.copyOf(business));
    }

    private static List<Capture> all(Capture fence, List<Capture> business) {
        List<Capture> all = new ArrayList<>(business);
        all.add(fence);
        return all;
    }

    private Capture capture(Connection connection, String name, boolean fence) throws SQLException {
        String[] parts = name.split("\\.");
        TableSchema table = new TableSchema();
        table.name = parts[1];
        table.database = parts[0];
        table.id = TableSchema.identity(table.database, "", table.name);
        table.sourceEngine = TYPE;
        try (PreparedStatement statement = query(connection, """
                SELECT ct.capture_instance,ct.source_object_id,ct.object_id,CONVERT(varchar(23),ct.create_date,121)
                FROM cdc.change_tables ct
                JOIN sys.tables t ON t.object_id=ct.source_object_id AND t.is_tracked_by_cdc=1
                JOIN sys.schemas s ON s.schema_id=t.schema_id
                WHERE s.name=? AND t.name=? AND t.is_memory_optimized=0 AND t.temporal_type=0
                """, parts[0], parts[1]); ResultSet rs = statement.executeQuery()) {
            require(rs.next(), "SQLSERVER_CAPTURE_INSTANCE_MISSING");
            Capture result = new Capture(name, rs.getString(1), rs.getInt(2), rs.getInt(3), rs.getString(4), table);
            require(identifier(result.name) && result.name.length() <= 100 && !rs.next(), "SQLSERVER_SINGLE_CAPTURE_INSTANCE_REQUIRED");
            readColumns(connection, result, fence);
            return result;
        }
    }

    private void readColumns(Connection connection, Capture capture, boolean fence) throws SQLException {
        TableSchema table = capture.schema;
        try (PreparedStatement statement = query(connection, """
                SELECT c.name,TYPE_NAME(c.system_type_id),c.max_length,c.precision,c.scale,c.is_nullable,
                       c.is_computed,c.is_hidden,c.encryption_type,cc.column_name,pk.key_ordinal
                FROM sys.columns c
                LEFT JOIN cdc.captured_columns cc ON cc.object_id=? AND cc.column_name=c.name
                LEFT JOIN (
                    SELECT ic.object_id,ic.column_id,ic.key_ordinal FROM sys.index_columns ic
                    JOIN sys.indexes i ON i.object_id=ic.object_id AND i.index_id=ic.index_id
                    WHERE i.is_primary_key=1
                ) pk ON pk.object_id=c.object_id AND pk.column_id=c.column_id
                WHERE c.object_id=? ORDER BY c.column_id
                """, capture.captureId, capture.sourceId); ResultSet rs = statement.executeQuery()) {
            Map<Integer,String> keys = new TreeMap<>();
            while (rs.next()) {
                var column = new TableSchema.Column();
                column.name = rs.getString(1);
                column.sourceType = rs.getString(2);
                column.length = rs.getInt(3);
                column.precision = rs.getInt(4);
                column.scale = rs.getInt(5);
                column.nullable = rs.getBoolean(6);
                require(!rs.getBoolean(7) && !rs.getBoolean(8) && rs.getObject(9) == null && column.name.equals(rs.getString(10))
                        && !column.name.startsWith("__$"), "SQLSERVER_CAPTURE_COLUMN_UNSUPPORTED");
                int key = rs.getInt(11);
                if (key > 0) keys.put(key, column.name);
                if (fence) {
                    require("id".equals(column.name) && "uniqueidentifier".equals(column.sourceType) && key == 1,
                            "SQLSERVER_FENCE_SCHEMA_INVALID");
                    column.type = TableSchema.Type.STRING;
                    column.length = 36;
                } else column.type = type(column);
                table.columns.add(column);
            }
            table.primaryKey.addAll(keys.values());
        }
        require(!fence || table.columns.size() == 1, "SQLSERVER_FENCE_SCHEMA_INVALID");
        table.validate();
    }

    private static TableSchema.Type type(TableSchema.Column column) {
        if ("nvarchar".equals(column.sourceType) || "nchar".equals(column.sourceType)) column.length /= 2;
        require(column.length > 0, "SQLSERVER_CDC_LOB_IMAGES_UNSUPPORTED");
        return switch (column.sourceType) {
            case "tinyint", "smallint", "int", "bigint" -> TableSchema.Type.INT64;
            case "decimal", "numeric" -> TableSchema.Type.DECIMAL;
            case "bit" -> TableSchema.Type.BOOLEAN;
            case "nvarchar", "nchar" -> TableSchema.Type.STRING;
            case "varbinary", "binary" -> TableSchema.Type.BYTES;
            default -> throw new IllegalStateException("SQLSERVER_CDC_TYPE_REQUIRES_PLAN");
        };
    }

    @Override public String type() { return TYPE; }

    @Override public List<TableSchema> discover() throws SQLException {
        return discoverWithPermissions(null);
    }

    List<TableSchema> discoverWithPermissions(FlowPermissionReview permissions) throws SQLException {
        try (Connection connection = connect()) {
            Catalog selected = bind(connection);
            if (permissions != null) permissions.sqlServerSource(connection,
                    selected.tables.stream().map(Capture::permissionScope).toList(), selected.fence.permissionScope());
            return selected.tables.stream().map(Capture::schema).toList();
        }
    }

    private synchronized Catalog bind(Connection connection) throws SQLException {
        Catalog current = inspect(connection);
        if (catalog == null) catalog = current;
        require(catalog.authority.equals(current.authority), "SQLSERVER_SOURCE_AUTHORITY_CHANGED");
        return catalog;
    }

    private SourcePosition position(Catalog bound, String lsn) {
        return new SourcePosition(1, TYPE, config.source.clusterId, Map.of("authority", bound.authority, "lsn", lsn));
    }

    private String checkpoint(Catalog bound, SourcePosition position) {
        require(position != null && position.getFormatVersion() == 1 && TYPE.equals(position.getSourceType())
                && config.source.clusterId.equals(position.getSourceId()) && bound.authority.equals(position.getPayload().get("authority")),
                "SQLSERVER_SOURCE_AUTHORITY_CHANGED");
        return validLsn(position.getPayload().get("lsn"));
    }

    private static String validLsn(String lsn) {
        require(lsn != null && lsn.matches("[a-f0-9]{20}") && !ZERO.equals(lsn), "SQLSERVER_CDC_LSN_UNAVAILABLE");
        return lsn;
    }

    private static String lsn(byte[] value) { return value == null ? null : HEX.formatHex(value); }

    private String high(Connection connection) throws SQLException {
        return validLsn(binaryScalar(connection, "SELECT sys.fn_cdc_get_max_lsn()"));
    }

    record RetentionEvidence(String table, String captureInstance, String checkpointLsn, String nextLsn, String minimumLsn) {}

    static final class RetentionGap extends IllegalStateException {
        final RetentionEvidence evidence;

        RetentionGap(RetentionEvidence evidence) {
            super("SQLSERVER_CDC_RETENTION_GAP");
            this.evidence = evidence;
        }
    }

    private void requireHistory(Connection connection, Catalog bound, String from, String high) throws SQLException {
        require(from.compareTo(high) <= 0, "SQLSERVER_CDC_POSITION_AHEAD_OF_CAPTURE");
        String next = validLsn(binaryScalar(connection, "SELECT sys.fn_cdc_increment_lsn(?)", HEX.parseHex(from)));
        for (Capture capture : all(bound.fence, bound.tables)) {
            String min = validLsn(binaryScalar(connection, "SELECT sys.fn_cdc_get_min_lsn(?)", capture.name));
            if (next.compareTo(min) < 0)
                throw new RetentionGap(new RetentionEvidence(capture.table, capture.name, from, next, min));
            try (PreparedStatement statement = query(connection,
                    "SELECT TOP(1) 1 FROM cdc.ddl_history WHERE object_id=? AND ddl_lsn>?",
                    capture.captureId, HEX.parseHex(from)); ResultSet rows = statement.executeQuery()) {
                require(!rows.next(), "SQLSERVER_CDC_DDL_REQUIRES_PLAN");
            }
        }
    }

    @Override public SourcePosition position() throws SQLException {
        try (Connection connection = connect()) {
            Catalog bound = bind(connection);
            String lsn = high(connection);
            requireHistory(connection, bound, lsn, lsn);
            return position(bound, lsn);
        }
    }

    SourcePosition proveHistoricalStart() throws SQLException {
        try (Connection connection = connect()) {
            Catalog bound = bind(connection);
            String start = validLsn(settings.startLsn);
            requireHistory(connection, bound, start, high(connection));
            try (var query = query(connection, "SELECT sys.fn_cdc_map_lsn_to_time(?)", HEX.parseHex(start));
                 var rows = query.executeQuery()) {
                require(rows.next() && rows.getTimestamp(1) != null, "SQLSERVER_HISTORICAL_START_BOUNDARY_UNAVAILABLE");
            }
            return position(bound, start);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        try (Connection connection = connect()) {
            Catalog bound = bind(connection);
            if (captured == null) return;
            String upper = high(connection);
            requireHistory(connection, bound, checkpoint(bound, captured), upper);
            for (SourcePosition dependency : dependencies)
                require(checkpoint(bound, dependency).compareTo(upper) <= 0, "SQLSERVER_SNAPSHOT_POSITION_AHEAD_OF_CAPTURE");
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!SqlServerSinkProfile.DRIVER.equals(driver)) return;
        try (Connection target = JdbcConnections.open(driver, url, user, password); Connection source = connect()) {
            String origin = databaseAuthority(source);
            String destination = scalar(target, GUID);
            require(destination != null && !origin.equalsIgnoreCase(destination), "SQLSERVER_SOURCE_TARGET_DATABASE_MUST_DIFFER");
        }
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        Catalog bound = Objects.requireNonNull(catalog, "SQLSERVER_SOURCE_NOT_BOUND");
        return checkpoint(bound, captured).compareTo(checkpoint(bound, required)) >= 0;
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        if (position == null || transactionId == null || !transactionId.startsWith("mssql:")) return false;
        Catalog bound = Objects.requireNonNull(catalog, "SQLSERVER_SOURCE_NOT_BOUND");
        return checkpoint(bound, position).compareTo(validLsn(transactionId.substring(6))) >= 0;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        Connection read = connect();
        try {
            Catalog bound = bind(read);
            Capture capture = bound.tables.stream().filter(item -> item.schema.id.equals(table.id)).findFirst().orElseThrow();
            read.setAutoCommit(false);
            try (Statement lock = read.createStatement()) {
                lock.setQueryTimeout(10);
                lock.execute("SET LOCK_TIMEOUT 5000");
                try (ResultSet ignored = lock.executeQuery("SELECT TOP(1) 1 FROM " + fq(capture.table) + " WITH (TABLOCKX,HOLDLOCK)")) {
                    ignored.next();
                }
            }
            String marker = UUID.randomUUID().toString();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.snapshotTimeoutMillis);
            String floor;
            try (Connection control = connect()) {
                floor = high(control);
                try (PreparedStatement insert = query(control,
                        "INSERT INTO " + fq(settings.fenceTable) + " ([id]) VALUES (CONVERT(uniqueidentifier,?))", marker)) {
                    insert.executeUpdate();
                }
                String baseline = awaitMarker(control, bound, marker, floor, deadline);
                bind(control);
                PreparedStatement rows = query(read, "SELECT " + capture.columns() + " FROM " + fq(capture.table));
                ResultSet result = rows.executeQuery();
                return new Snapshot() {
                    @Override public SourcePosition baseline() { return position(bound, baseline); }
                    @Override public List<List<Cell>> next(int maximumRows) throws Exception {
                        List<List<Cell>> batch = new ArrayList<>();
                        while (batch.size() < maximumRows) {
                            require(System.nanoTime() < deadline, "SQLSERVER_SNAPSHOT_TIMEOUT");
                            if (!result.next()) break;
                            batch.add(values(result, capture.schema, 1));
                        }
                        return batch;
                    }
                    @Override public void close() throws SQLException {
                        try (read; rows; result) { read.rollback(); }
                    }
                };
            }
        } catch (Exception failure) {
            try { read.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private String awaitMarker(Connection control, Catalog bound, String marker, String floor, long deadline) throws Exception {
        while (System.nanoTime() < deadline) {
            String high = high(control);
            String seen = binaryScalar(control, "SELECT TOP(1) [__$start_lsn] FROM " + bound.fence.changes()
                    + " WHERE [__$operation]=2 AND [id]=CONVERT(uniqueidentifier,?) AND [__$start_lsn]<=?", marker, HEX.parseHex(high));
            if (seen != null) {
                require(seen.compareTo(floor) > 0, "SQLSERVER_SNAPSHOT_FENCE_INVALID");
                requireHistory(control, bound, floor, high);
                return seen;
            }
            Thread.sleep(Math.min(250, config.pollIntervalMillis));
        }
        throw new IllegalStateException("SQLSERVER_SNAPSHOT_FENCE_TIMEOUT");
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws Exception {
        validateFailover(captured, List.of());
        Catalog bound = catalog;
        String initial = checkpoint(bound, captured);
        return new CaptureStream(receiver, bound, initial);
    }

    private final class CaptureStream implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private volatile boolean closed;
        private volatile Exception failure;

        CaptureStream(Receiver receiver, Catalog bound, String initial) {
            this.receiver = receiver;
            thread = Thread.ofVirtual().name("sqlserver-cdc").start(() -> {
                String from = initial;
                try {
                    while (!closed) {
                        Window batch = poll(bound, from);
                        if (batch.transaction != null) receiver.committed(batch.transaction);
                        if (from.equals(batch.high)) Thread.sleep(config.pollIntervalMillis);
                        from = batch.high;
                    }
                } catch (Exception interrupted) {
                    if (!closed) failure = interrupted;
                }
            });
        }
        @Override public void check() throws Exception { if (failure != null) throw failure; }
        @Override public void close() throws InterruptedException {
            closed = true;
            receiver.cancelled();
            thread.interrupt();
            thread.join(1000);
        }
    }

    private Window poll(Catalog bound, String from) throws SQLException {
        try (Connection connection = connect()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET TRANSACTION ISOLATION LEVEL SNAPSHOT");
            }
            connection.setAutoCommit(false);
            bind(connection);
            String upper = high(connection);
            requireHistory(connection, bound, from, upper);
            if (from.equals(upper)) return new Window(upper, null);
            String commit = null;
            for (Capture capture : bound.tables) {
                String lsn = binaryScalar(connection, "SELECT TOP(1) [__$start_lsn] FROM " + capture.changes()
                        + " WHERE [__$start_lsn]>? AND [__$start_lsn]<=? ORDER BY [__$start_lsn]", HEX.parseHex(from), HEX.parseHex(upper));
                if (lsn != null && (commit == null || lsn.compareTo(commit) < 0)) commit = lsn;
            }
            SourceTransaction transaction = new SourceTransaction();
            if (commit == null) {
                commit = upper;
                transaction.kind = SourceTransaction.Kind.BARRIER;
            } else {
                readTransaction(connection, bound, commit, transaction);
            }
            transaction.id = "mssql:" + commit;
            transaction.position = position(bound, commit);
            transaction.streamGeneration = generation;
            transaction.validate();
            connection.rollback();
            return new Window(commit, transaction);
        }
    }

    private void readTransaction(Connection connection, Catalog bound, String commit, SourceTransaction transaction) throws SQLException {
        List<Row> images = new ArrayList<>();
        long limit = 2L * config.maxTransactionRows;
        for (Capture capture : bound.tables) {
            try (PreparedStatement statement = query(connection, "SELECT [__$command_id],[__$seqval],[__$operation],"
                    + capture.columns() + " FROM " + capture.changes() + " WHERE [__$start_lsn]=?",
                    HEX.parseHex(commit)); ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    int command = rows.getInt(1);
                    String sequence = lsn(rows.getBytes(2));
                    require(command > 0 && sequence != null, "SQLSERVER_CDC_COMMAND_ORDER_UNAVAILABLE");
                    require(images.size() < limit, "SQLSERVER_TRANSACTION_ROW_LIMIT");
                    images.add(new Row(capture.schema.id, command, sequence, rows.getInt(3), values(rows, capture.schema, 4)));
                }
            }
        }
        transaction.changes = changes(commit, images, config.maxTransactionRows);
    }

    static List<Change> changes(String commit, List<Row> images, int maximumRows) {
        Comparator<Row> order = Comparator.comparingInt(Row::command).thenComparing(Row::sequence)
                .thenComparing(Row::tableId).thenComparingInt(Row::operation);
        List<Row> sorted = images.stream().sorted(order).toList();
        List<Change> changes = new ArrayList<>();
        for (int i = 0; i < sorted.size(); i++) {
            Row row = sorted.get(i);
            require(i == 0 || order.compare(sorted.get(i-1), row) != 0, "SQLSERVER_CDC_DUPLICATE_ORDER_KEY");
            Change change = new Change();
            change.eventId = "mssql:" + commit + ":" + changes.size();
            change.tableId = row.tableId;
            switch (row.operation) {
                case 1 -> { change.operation = Change.Operation.DELETE; change.before = row.values; }
                case 2 -> { change.operation = Change.Operation.INSERT; change.after = row.values; }
                case 3 -> {
                    require(i + 1 < sorted.size(), "SQLSERVER_CDC_UPDATE_PAIR_MISSING");
                    Row after = sorted.get(++i);
                    require(after.tableId.equals(row.tableId) && after.command == row.command
                            && after.sequence.equals(row.sequence) && after.operation == 4, "SQLSERVER_CDC_UPDATE_PAIR_INVALID");
                    change.operation = Change.Operation.UPDATE;
                    change.before = row.values;
                    change.after = after.values;
                }
                default -> throw new IllegalStateException("SQLSERVER_CDC_OPERATION_UNSUPPORTED");
            }
            require(changes.size() < maximumRows, "SQLSERVER_TRANSACTION_ROW_LIMIT");
            changes.add(change);
        }
        return changes;
    }

    private static List<Cell> values(ResultSet rows, TableSchema schema, int first) throws SQLException {
        List<Cell> values = new ArrayList<>(schema.columns.size());
        for (TableSchema.Column column : schema.columns) {
            String value;
            if (column.type == TableSchema.Type.BYTES) {
                byte[] bytes = rows.getBytes(first);
                value = bytes == null ? null : Base64.getEncoder().encodeToString(bytes);
            } else if (column.type == TableSchema.Type.BOOLEAN) {
                boolean bit = rows.getBoolean(first);
                value = rows.wasNull() ? null : Boolean.toString(bit);
            } else value = rows.getString(first);
            values.add(Cell.value(value));
            first++;
        }
        return values;
    }

    private static PreparedStatement query(Connection connection, String sql, Object... parameters) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(15);
            for (int i = 0; i < parameters.length; i++) statement.setObject(i + 1, parameters[i]);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static String binaryScalar(Connection connection, String sql, Object... parameters) throws SQLException {
        try (PreparedStatement statement = query(connection, sql, parameters); ResultSet rows = statement.executeQuery()) {
            return rows.next() ? lsn(rows.getBytes(1)) : null;
        }
    }

    private static String scalar(Connection connection, String sql) throws SQLException {
        try (PreparedStatement statement = query(connection, sql); ResultSet rows = statement.executeQuery()) {
            return rows.next() ? rows.getString(1) : null;
        }
    }

    @Override public void close() {}
}
