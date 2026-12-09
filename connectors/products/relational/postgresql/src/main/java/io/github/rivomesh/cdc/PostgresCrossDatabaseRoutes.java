package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.Set;
import java.util.stream.Collectors;

/** Native PostgreSQL route inspection and prepared-transaction control. */
final class PostgresCrossDatabaseRoutes implements JdbcCrossDatabaseRoutes, JdbcCrossDatabaseRoutes.CutoverStore {
    static final PostgresCrossDatabaseRoutes INSTANCE = new PostgresCrossDatabaseRoutes();

    private PostgresCrossDatabaseRoutes() {}

    @Override
    public io.github.rivomesh.api.JdbcBucketMaintenance buckets() {
        return PostgresBucketMaintenance.INSTANCE;
    }

    @Override
    public boolean managedWriterSettings(Connection connection) throws SQLException {
        try (var statement=connection.createStatement();var row=statement.executeQuery("""
                SELECT current_user=session_user AND current_setting('fsync')='on'
                       AND current_setting('full_page_writes')='on' AND current_setting('wal_level')<>'minimal'
                       AND current_setting('max_prepared_transactions')::integer >= 2
                """)) {
            return row.next() && row.getBoolean(1);
        }
    }

    @Override
    public Connection connect(String endpoint, String username, String password, long loginMillis) throws SQLException {
        String url = endpoint + (endpoint.contains("?") ? "&" : "?")
                +"loginTimeout="+(loginMillis/1000.0)+"&connectTimeout=3&socketTimeout=5&cancelSignalTimeout=1";
        var properties = new Properties();
        if (username != null) properties.setProperty("user", username);
        if (password != null) properties.setProperty("password", password);
        // Connect without extra session queries before the per-connection deadline guard is installed.
        var connection = new org.postgresql.Driver().connect(url, properties);
        if (connection == null) throw new SQLException("DRIVER_URL_MISMATCH", "08001");
        return connection;
    }

    @Override
    public void pin(Connection connection, Relation relation, boolean readOnly) throws SQLException {
        connection.setAutoCommit(false);
        try(var sql=connection.createStatement()){
            sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ " + (readOnly ? "READ ONLY" : "READ WRITE"));
            sql.execute("SET LOCAL search_path TO pg_catalog");
            sql.execute("SET LOCAL row_security TO off");
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL statement_timeout='5s'");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("LOCK TABLE ONLY "+qualified(relation) + (readOnly ? " IN ACCESS SHARE" : " IN SHARE") + " MODE NOWAIT");
        }
    }

    @Override
    public Database physicalDatabase(Connection connection, boolean pinnedReadOnly)throws SQLException {
        try(var sql=connection.createStatement();var rows=sql.executeQuery("""
                SELECT system_identifier::text,(SELECT oid::text FROM pg_database WHERE datname=current_database()),
                    current_setting('server_version_num')::int,current_setting('server_encoding'),pg_is_in_recovery(),
                    current_setting('transaction_read_only'),current_setting('transaction_isolation') FROM pg_control_system()
                """)){
            if(!rows.next()||rows.getString(1)==null||rows.getString(2)==null||rows.getInt(3)/10_000!=17
                    ||!"UTF8".equals(rows.getString(4))||rows.getBoolean(5)
                    ||pinnedReadOnly&&(!"on".equals(rows.getString(6))||!"repeatable read".equals(rows.getString(7))))
                throw fail("CROSS_DATABASE_ROUTE_POSTGRES_PROFILE_UNSUPPORTED");
            return new Database(rows.getString(1),rows.getString(2));
        }
    }

    @Override
    public RelationEvidence observeRelation(Connection c, Relation relation) throws SQLException {
        var maintenance = PostgresTargetMaintenance.INSTANCE;
        String oid = maintenance.verifyPlainRelation(c, relation);
        maintenance.verifyForeignKeyScope(c, oid, Set.of());
        try(var query=c.prepareStatement("SELECT pg_relation_filenode(oid)::text FROM pg_class WHERE oid=?::oid AND relpersistence='p'")){
            query.setString(1,oid);
            try(var rows=query.executeQuery()){
                if(!rows.next()||rows.getString(1)==null)throw fail("CROSS_DATABASE_ROUTE_RELATION_UNSUPPORTED");
                return new RelationEvidence(oid, rows.getString(1), catalog(c, oid));
            }
        }
    }

    private static String catalog(Connection c,String oid)throws SQLException {
        var entries=new ArrayList<String>();
        try(var query=c.prepareStatement("""
                WITH relation AS (SELECT ?::oid AS id)
                SELECT jsonb_build_array('column',a.attnum,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
                    a.attidentity,a.attgenerated,n.nspname,co.collname,co.collprovider,co.collisdeterministic,
                    pg_get_expr(d.adbin,d.adrelid))::text AS entry
                FROM relation r JOIN pg_attribute a ON a.attrelid=r.id
                    LEFT JOIN pg_attrdef d ON d.adrelid=r.id AND d.adnum=a.attnum
                    LEFT JOIN pg_collation co ON co.oid=a.attcollation LEFT JOIN pg_namespace n ON n.oid=co.collnamespace
                WHERE a.attnum>0 AND NOT a.attisdropped
                UNION ALL SELECT jsonb_build_array('constraint',k.contype,k.convalidated,pg_get_constraintdef(k.oid))::text
                FROM relation r JOIN pg_constraint k ON k.conrelid=r.id
                UNION ALL SELECT jsonb_build_array('index',am.amname,i.indisunique,i.indisprimary,i.indisvalid,i.indisready,i.indislive,
                    i.indnkeyatts,i.indnatts,i.indnullsnotdistinct,pg_get_expr(i.indpred,i.indrelid),
                    ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,false) FROM generate_series(1,i.indnatts::int) k ORDER BY k))::text
                FROM relation r JOIN pg_index i ON i.indrelid=r.id JOIN pg_class idx ON idx.oid=i.indexrelid
                    JOIN pg_am am ON am.oid=idx.relam ORDER BY entry LIMIT 513
                """)){
            query.setString(1,oid);
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    if(entries.size()==512)throw fail("CROSS_DATABASE_ROUTE_CATALOG_LIMIT");
                    entries.add(rows.getString(1));
                }
            }
        }
        return Codec.sha256(Codec.encode(entries));
    }

    @Override
    public void requireUnclaimed(Connection c, Relation ownership, Relation job) throws SQLException {
        try(var query=c.prepareStatement("SELECT to_regclass(?),to_regclass(?)")){
            query.setString(1, qualified(ownership));
            query.setString(2, qualified(job));
            try(var rows=query.executeQuery()){
                rows.next();
                if(rows.getString(1)!=null||rows.getString(2)!=null) throw fail("CROSS_DATABASE_ROUTE_CANDIDATE_NOT_ISOLATED");
            }
        }
    }

    @Override
    public PreparedStatement scan(Connection c, Relation relation, TableSchema table, int limit) throws SQLException {
        String columns = table.columns.stream().map(column -> {
            String identifier = PostgresqlTargetProtocol.quote(column.name);
            String expression = PostgresTargetMaintenance.comparisonProjection(column, identifier);
            return expression == null ? identifier : expression;
        }).collect(Collectors.joining(","));
        String order=table.primaryKey.stream().map(key->PostgresqlTargetProtocol.quote(key)
                +(table.columns.get(table.column(key)).type==TableSchema.Type.STRING?" COLLATE pg_catalog.\"C\"":""))
                .collect(Collectors.joining(","));
        var query = c.prepareStatement("SELECT " + columns + " FROM " + qualified(relation)
                + " ORDER BY " + order + " LIMIT " + limit);
        return page(query);
    }

    @Override
    public PreparedStatement scanBucket(Connection connection, Relation relation, String key, int limit) throws SQLException {
        return PostgresBucketMaintenance.INSTANCE.scanRows(connection, relation, key, limit);
    }

    @Override
    public void replaceBucketRows(Connection connection, Relation relation, List<String> rows) throws SQLException {
        PostgresBucketMaintenance.INSTANCE.replaceRows(connection, relation, rows);
    }

    private static PreparedStatement page(PreparedStatement query) throws SQLException {
        try {
            query.setFetchSize(64);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override
    public void configureParticipant(Connection connection) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("SET search_path TO pg_catalog");
            sql.execute("SET statement_timeout='5s'");
            sql.execute("SET synchronous_commit TO on");
        }
    }

    @Override
    public Participant participant(Connection connection) throws SQLException {
        try (var statement = connection.createStatement(); var row = statement.executeQuery("""
                SELECT current_user,session_user,current_setting('fsync'),current_setting('full_page_writes'),
                    current_setting('max_prepared_transactions')::integer,current_setting('wal_level'),
                    (SELECT oid::text FROM pg_roles WHERE rolname=current_user)
                """)) {
            if (!row.next() || !row.getString(1).equals(row.getString(2)) || !"on".equals(row.getString(3))
                    || !"on".equals(row.getString(4)) || row.getInt(5) < 1 || "minimal".equals(row.getString(6)))
                throw fail("CROSS_DATABASE_ROUTE_PREPARED_TRANSACTION_PROFILE_UNSUPPORTED");
            var roleId = row.getString(7);
            if (roleId == null) throw fail("CROSS_DATABASE_ROUTE_PARTICIPANT_ROLE_CHANGED");
            return new Participant(row.getString(1), roleId);
        }
    }

    @Override
    public boolean lockCoordinator(Connection connection, long key) throws SQLException {
        try (var query = connection.prepareStatement("SELECT pg_try_advisory_lock(?::bigint)::text")) {
            query.setLong(1, key);
            try (var rows = query.executeQuery()) {
                return rows.next() && "true".equals(rows.getString(1));
            }
        }
    }

    @Override
    public List<Prepared> prepared(Connection connection, String prefix) throws SQLException {
        var prepared = new ArrayList<Prepared>();
        try (var query = connection.prepareStatement("""
                SELECT gid,owner,transaction::text FROM pg_prepared_xacts
                WHERE database=current_database() AND left(gid,length(?))=? LIMIT 2
                """)) {
            query.setString(1, prefix);
            query.setString(2, prefix);
            try (var rows = query.executeQuery()) {
                while (rows.next()) prepared.add(new Prepared(rows.getString(1), rows.getString(2), rows.getString(3)));
            }
        }
        return prepared;
    }

    @Override
    public boolean hasPrepareCapacity(Connection connection) throws SQLException {
        try (var sql = connection.createStatement(); var rows = sql.executeQuery("""
                SELECT ((SELECT count(*) FROM pg_prepared_xacts) <
                    current_setting('max_prepared_transactions')::int)::text
                """)) {
            return !rows.next() || !"false".equals(rows.getString(1));
        }
    }

    @Override
    public String transactionId(Connection connection) throws SQLException {
        try (var sql = connection.createStatement(); var rows = sql.executeQuery("SELECT pg_current_xact_id()::xid::text")) {
            return rows.next() ? rows.getString(1) : null;
        }
    }

    @Override
    public void prepare(Connection connection, String id) throws SQLException {
        preparedCommand(connection, "PREPARE TRANSACTION", id);
    }

    @Override
    public void resolvePrepared(Connection connection, String id, boolean commit) throws SQLException {
        preparedCommand(connection, commit ? "COMMIT PREPARED" : "ROLLBACK PREPARED", id);
    }

    @Override
    public boolean prepareCapacityFailure(SQLException failure) {
        return "53200".equals(failure.getSQLState());
    }

    @Override
    public String relationObjectId(Connection connection, String qualifiedName) throws SQLException {
        return scalar(connection, "SELECT to_regclass(?)::oid::text", qualifiedName);
    }

    @Override
    public String relationObjectId(Connection connection, Relation relation) throws SQLException {
        return relationObjectId(connection, qualified(relation));
    }

    @Override
    public boolean namespaceExists(Connection connection, String namespace) throws SQLException {
        return scalar(connection, "SELECT to_regnamespace(?)::text", PostgresqlTargetProtocol.quote(namespace)) != null;
    }

    @Override
    public String namespaceOwner(Connection connection, String namespace) throws SQLException {
        return scalar(connection, "SELECT nspowner::text FROM pg_namespace WHERE nspname=?", namespace);
    }

    @Override
    public void createIntentRegistry(Connection connection, Relation registry) throws SQLException {
        String table = qualified(registry);
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS " + table
                    + " (operation UUID PRIMARY KEY,scope_key VARCHAR(64) NOT NULL,proof VARCHAR(64) NOT NULL,"
                    + "state VARCHAR(8) NOT NULL CHECK(state IN ('PENDING','APPLIED','ABORTED')))");
            statement.execute("CREATE UNIQUE INDEX IF NOT EXISTS _rivomesh_route_cutover_one_active ON " + table
                    + " (scope_key) WHERE state='PENDING'");
        }
    }

    @Override
    public CutoverStore cutoverStore() { return this; }

    @Override
    public void createNamespace(Connection connection, String schema, boolean ifMissing) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + (ifMissing ? "IF NOT EXISTS " : "") + PostgresqlTargetProtocol.quote(schema));
        }
    }

    @Override
    public List<IntentReservation> activeReservations(Connection connection, Relation registry, String scope, UUID operation)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT operation,proof,state FROM " + qualified(registry)
                + " WHERE scope_key=? AND (operation=? OR state='PENDING') LIMIT 2")) {
            query.setString(1, scope);
            query.setObject(2, operation);
            try (var rows = query.executeQuery()) {
                var result = new ArrayList<IntentReservation>(2);
                while (rows.next())
                    result.add(new IntentReservation(rows.getObject(1, UUID.class), rows.getString(2), rows.getString(3)));
                return List.copyOf(result);
            }
        }
    }

    @Override
    public int reserve(Connection connection, Relation registry, String scope, UUID operation, String proof)
            throws SQLException {
        try (var query = connection.prepareStatement("INSERT INTO " + qualified(registry) + " VALUES (?,?,?,'PENDING')")) {
            query.setObject(1, operation);
            query.setString(2, scope);
            query.setString(3, proof);
            return query.executeUpdate();
        }
    }

    @Override
    public int settle(Connection connection, Relation registry, String scope, UUID operation, String proof, String state)
            throws SQLException {
        try (var query = connection.prepareStatement("UPDATE " + qualified(registry)
                + " SET state=? WHERE scope_key=? AND operation=? AND proof=? AND state='PENDING'")) {
            query.setString(1, state);
            query.setString(2, scope);
            query.setObject(3, operation);
            query.setString(4, proof);
            return query.executeUpdate();
        }
    }

    @Override
    public Receipt readReceipt(Connection connection, Relation job, String pipeline, String subscription, String generation,
                               long sequence) throws SQLException {
        try (var query = connection.prepareStatement("SELECT epoch,transaction_id,transaction_hash FROM " + qualified(job)
                + " WHERE pipeline_id=? AND subscription_id=? AND generation=? AND stream_seq=?")) {
            query.setString(1, pipeline);
            query.setString(2, subscription);
            query.setString(3, generation);
            query.setLong(4, sequence);
            try (var rows = query.executeQuery()) {
                return rows.next() ? new Receipt(rows.getLong(1), rows.getString(2), rows.getString(3)) : null;
            }
        }
    }

    @Override
    public int retireReceipt(Connection connection, Relation job, String pipeline, String subscription, long epoch,
                             String currentFingerprint, String retiredFingerprint) throws SQLException {
        return PostgresReceiptFingerprints.INSTANCE.replace(connection, job, Scope.atEpoch(pipeline, subscription, epoch),
                currentFingerprint, retiredFingerprint);
    }

    @Override
    public ReceiptDocument readReceiptDocument(Connection connection, Relation relation, String pipeline, String subscription,
                                               String tableId, String fingerprint, boolean forUpdate, String ambiguityCode)
            throws SQLException {
        String sql = "SELECT to_jsonb(r)::text,(to_jsonb(r)-'fingerprint')::text FROM " + qualified(relation)
                + " r WHERE pipeline_id=? AND subscription_id=?"
                + (tableId == null ? "" : " AND table_id=?")
                + (fingerprint == null ? "" : " AND fingerprint=?")
                + (forUpdate ? " FOR UPDATE" : "");
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, pipeline);
            query.setString(2, subscription);
            int next = 3;
            if (tableId != null) query.setString(next++, tableId);
            if (fingerprint != null) query.setString(next, fingerprint);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var receipt = new ReceiptDocument(rows.getString(1), rows.getString(2));
                if (rows.next()) throw fail(ambiguityCode);
                return receipt;
            }
        }
    }

    @Override
    public int insertReceiptDocument(Connection connection, Relation relation, String document, String fingerprint)
            throws SQLException {
        String table = qualified(relation);
        String merge = fingerprint == null ? "" : " || jsonb_build_object('fingerprint', ?::text)";
        try (var insert = connection.prepareStatement("INSERT INTO " + table
                + " SELECT (jsonb_populate_record(NULL::" + table + ", ?::jsonb" + merge + ")).*")) {
            insert.setString(1, document);
            if (fingerprint != null) insert.setString(2, fingerprint);
            return insert.executeUpdate();
        }
    }

    @Override
    public void addLegacyGapReceiptFields(Connection connection, Relation relation) throws SQLException {
        try (var ddl = connection.createStatement()) {
            ddl.execute("ALTER TABLE " + qualified(relation)
                    + " ADD COLUMN skip_operation VARCHAR(128), ADD COLUMN skip_hash VARCHAR(64)");
        }
    }

    @Override
    public int writeCommitWitness(Connection connection, Relation witness, String proof) throws SQLException {
        String table = qualified(witness);
        try (var ddl = connection.createStatement()) {
            ddl.execute("CREATE TABLE " + table + " (proof VARCHAR(64) PRIMARY KEY)");
        }
        try (var insert = connection.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
            insert.setString(1, proof);
            return insert.executeUpdate();
        }
    }

    @Override
    public String readCommitWitness(Connection connection, Relation witness, String ambiguityCode) throws SQLException {
        try (var query = connection.createStatement(); var rows = query.executeQuery("SELECT proof FROM " + qualified(witness))) {
            if (!rows.next()) return null;
            String proof = rows.getString(1);
            if (rows.next()) throw fail(ambiguityCode);
            return proof;
        }
    }

    @Override
    public void beginRecoveryInspection(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        try (var query = connection.createStatement()) {
            query.execute("""
                    SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
                    SET LOCAL search_path TO pg_catalog;
                    SET LOCAL row_security TO off;
                    SET LOCAL statement_timeout='2s';
                    SET LOCAL lock_timeout='250ms'
                    """);
        }
    }

    @Override
    public boolean trustedRecoveryTable(Connection connection, String qualifiedName) throws SQLException {
        String kind = scalar(connection, """
                SELECT relkind::text || relpersistence::text || relrowsecurity::text
                FROM pg_class WHERE oid=to_regclass(?)
                """, qualifiedName);
        if (kind == null) return false;
        if (!"rpfalse".equals(kind)) throw new SQLException("Invalid native recovery object");
        return true;
    }

    @Override
    public boolean trustedRecoveryTable(Connection connection, Relation relation) throws SQLException {
        return trustedRecoveryTable(connection, qualified(relation));
    }

    @Override
    public IntentReservation readIntentReservation(Connection connection, Relation registry, String scope, UUID operation, String state)
            throws SQLException {
        String filter = state == null ? "operation=?" : "state=?";
        try (var query = connection.prepareStatement("SELECT operation,proof,state FROM ONLY " + qualified(registry)
                + " WHERE scope_key=? AND " + filter + " LIMIT 2")) {
            query.setString(1, scope);
            query.setObject(2, state == null ? operation : state);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var result = new IntentReservation(rows.getObject(1, UUID.class), rows.getString(2), rows.getString(3));
                if (rows.next()) throw new SQLException("Invalid native reservation");
                return result;
            }
        }
    }

    @Override
    public String currentJournalFingerprint(Connection connection, Relation job, String pipeline) throws SQLException {
        return scalar(connection, "SELECT fingerprint FROM ONLY " + qualified(job) + " WHERE pipeline_id=?", pipeline);
    }

    @Override
    public WitnessObservation observeRecoveryWitness(Connection connection, Relation witness) throws SQLException {
        String table = qualified(witness);
        if (!trustedRecoveryTable(connection, table)) return WitnessObservation.ABSENT;
        String observed = scalar(connection, "SELECT (count(*)=1 AND bool_and(proof ~ '^[a-f0-9]{64}$'))::text FROM "
                + "(SELECT proof FROM ONLY " + table + " LIMIT 2) witness");
        return "true".equals(observed) ? WitnessObservation.OBSERVED : WitnessObservation.CONFLICT;
    }

    private static String scalar(Connection connection, String sql, String... arguments) throws SQLException {
        try (var query = connection.prepareStatement(sql)) {
            for (int i = 0; i < arguments.length; i++) query.setString(i + 1, arguments[i]);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                String result = rows.getString(1);
                if (rows.next()) throw new SQLException("Ambiguous native recovery observation");
                return result;
            }
        }
    }

    private static void preparedCommand(Connection connection, String command, String id) throws SQLException {
        if (id == null || !id.matches("[A-Za-z0-9_:-]{1,199}"))
            throw new IllegalArgumentException("JDBC_PREPARED_TRANSACTION_ID_INVALID");
        try (var sql = connection.createStatement()) { sql.execute(command + " '" + id + "'"); }
    }

    private static String qualified(Relation relation) {
        return PostgresqlTargetProtocol.quote(relation.schema()) + "." + PostgresqlTargetProtocol.quote(relation.name());
    }

    private static IllegalStateException fail(String code) { return new IllegalStateException(code); }
}
