package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.DatabaseSourceProvider.Context;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.gaussdb.jdbc.Driver;
import io.github.rivomesh.gaussdb.jdbc.PGConnection;
import io.github.rivomesh.gaussdb.jdbc.replication.LogSequenceNumber;
import io.github.rivomesh.gaussdb.jdbc.replication.PGReplicationStream;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Native single-primary openGauss pgoutput in a PG-compatible UTF-8 database. */
final class OpenGaussCdcSource implements SourceAdapter {
    static final String TYPE = "OPENGAUSS";
    private static final String RELEASE = "7.0.0-RC3";
    private static final String DRIVER = "io.github.rivomesh.gaussdb.jdbc.Driver";
    private static final String IDENTIFY = "IDENTIFY_SYSTEM";
    private final Context context;
    private final GaussDbSnapshotSettings.Login source;
    private final OpenGaussSourceProvider.Settings options;
    private final String generation;
    private final String slot;
    private final Identity identity;
    private final PostgresSourcePosition positions;
    private Map<Integer, TableSchema> tables = Map.of();

    private record Identity(String system, String timeline, String database) {}
    private record Slot(long restart, long confirmed, boolean active) {}
    private record Cut(long lsn, String snapshot) {}

    static void validate(OpenGaussSourceProvider.Settings options, int maximumRows) {
        var source = options.login();
        if (source.url() == null || !source.url().startsWith("jdbc:postgresql://")
                || source.url().contains(",") || source.database() == null || source.database().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.username() == null || source.username().isBlank() || !source.noOtherNodes()
                || !Set.of("AUTO", "SINGLE").contains(source.topology()) || maximumRows < 1
                || options.publication() == null || !options.publication().matches("[a-z_][a-z0-9_]{0,30}")
                || options.slotPrefix() == null || !options.slotPrefix().matches("[a-z_][a-z0-9_]{0,30}"))
            throw new IllegalArgumentException("OPENGAUSS_SOURCE_CONFIG_INVALID");
        var parsed = PgJdbcEndpoint.parse(source.url());
        if (parsed == null || Set.of("replication", "assumeMinServerVersion", "preferQueryMode", "user", "password", "options")
                .stream().anyMatch(parsed::containsKey))
            throw new IllegalArgumentException("OPENGAUSS_SOURCE_URL_INVALID");
        if (source.expectedVersion() != null && !RELEASE.equals(source.expectedVersion()))
            throw new IllegalArgumentException("OPENGAUSS_SOURCE_VERSION_UNSUPPORTED");
        if (options.unsupportedOptions()) throw new IllegalArgumentException("OPENGAUSS_SOURCE_OPTION_UNSUPPORTED");
        if (options.targetEngines().stream().anyMatch(engine -> !Set.of("PROVIDED_JDBC", "OPENGAUSS", "MYSQL").contains(engine)))
            throw new IllegalArgumentException("OPENGAUSS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
    }

    OpenGaussCdcSource(OpenGaussSourceProvider.Settings settings, Context context) throws Exception {
        validate(settings, context.maximumRows());
        this.context = context;
        this.source = settings.login();
        this.options = settings;
        this.generation = context.generation();
        this.slot = options.slotPrefix() + "_" + Codec.sha256(context.pipelineId() + "\n" + generation).substring(0, 16);
        try (var sql=sql();var query=sql.createStatement();var row=query.executeQuery("""
                SELECT pg_catalog.version(),current_setting('sql_compatibility'),current_setting('wal_level'),
                       current_setting('enable_subscription'),current_setting('server_encoding'),pg_is_in_recovery()
                """)) {
            if (!row.next() || !row.getString(1).startsWith("(openGauss "+RELEASE+" "))
                throw failure("OPENGAUSS_SOURCE_VERSION_UNSUPPORTED");
            if (!"PG".equals(row.getString(2)) || !"logical".equals(row.getString(3)) || !"on".equals(row.getString(4))
                    || !"UTF8".equals(row.getString(5)) || row.getBoolean(6))
                throw failure("OPENGAUSS_LOGICAL_PRIMARY_REQUIRED");
        }
        try (var wire=replication()) {
            identity=identify(wire);
            if (!source.database().equals(identity.database)) throw failure("OPENGAUSS_SOURCE_DATABASE_CHANGED");
        }
        positions=new PostgresSourcePosition(TYPE,source.clusterId(),identity.system,identity.timeline,slot,Map.of());
    }

    private Connection sql() throws SQLException {
        return context.jdbc().open(DRIVER,source.url(),source.username(),source.password(),Map.of());
    }

    private Connection replication() throws SQLException {
        var props=new Properties();
        props.setProperty("user",source.username());
        if (source.password()!=null) props.setProperty("password",source.password());
        props.setProperty("replication","database");
        props.setProperty("assumeMinServerVersion","9.4");
        props.setProperty("preferQueryMode","simple");
        var connection=new Driver().connect(source.url(),props);
        if (connection==null) throw new SQLException("OPENGAUSS_SOURCE_URL_INVALID","08001");
        return connection;
    }

    private static Identity identify(Connection connection) throws SQLException {
        try (var query=connection.createStatement();var row=query.executeQuery(IDENTIFY)) {
            if (!row.next()) throw failure("OPENGAUSS_SOURCE_IDENTITY_UNAVAILABLE");
            return new Identity(row.getString(1),row.getString(2),row.getString(4));
        }
    }

    private void requireIdentity(Connection connection) throws SQLException {
        if (!identity.equals(identify(connection))) throw failure("OPENGAUSS_SOURCE_IDENTITY_CHANGED");
    }

    private Slot slot(Connection connection,String name) throws SQLException {
        try (var query=connection.prepareStatement("""
                SELECT database,plugin,restart_lsn::text,confirmed_flush::text,active
                FROM pg_catalog.pg_replication_slots WHERE slot_name=?
                """)) {
            query.setString(1,name);
            try (var row=query.executeQuery()) {
                if (!row.next()) return null;
                if (!source.database().equals(row.getString(1)) || !"pgoutput".equals(row.getString(2)))
                    throw failure("OPENGAUSS_SLOT_SCOPE_CHANGED");
                if (row.getString(3)==null || row.getString(4)==null)
                    throw failure("OPENGAUSS_REQUIRED_WAL_UNAVAILABLE");
                return new Slot(PostgresSourcePosition.parse(row.getString(3)),
                        PostgresSourcePosition.parse(row.getString(4)),row.getBoolean(5));
            }
        }
    }

    private Cut createSlot(Connection wire,String name) throws SQLException {
        try (var query=wire.createStatement();
             var row=query.executeQuery("CREATE_REPLICATION_SLOT "+name+" LOGICAL pgoutput")) {
            if (!row.next()) throw failure("OPENGAUSS_SLOT_CREATE_FAILED");
            String snapshot=row.getString(3);
            if (snapshot==null || !snapshot.matches("[0-9A-Fa-f-]{8,80}"))
                throw failure("OPENGAUSS_SNAPSHOT_ID_INVALID");
            return new Cut(PostgresSourcePosition.parse(row.getString(2)),snapshot);
        }
    }

    @Override public String type() { return TYPE; }

    @Override public SourcePosition position() throws Exception {
        try (var sql=sql();var wire=replication()) {
            requireIdentity(wire);
            var existing=slot(sql,slot);
            return positions.at(existing==null?createSlot(wire,slot).lsn:existing.confirmed);
        }
    }

    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> dependencies) throws Exception {
        try (var wire=replication();var sql=sql()) {
            requireIdentity(wire);
            if (captured==null) return;
            for (var dependency:dependencies) positions.lsn(dependency);
            long durable=positions.lsn(captured);
            var existing=slot(sql,slot);
            if (existing==null || Long.compareUnsigned(existing.restart,durable)>0)
                throw failure("OPENGAUSS_REQUIRED_WAL_UNAVAILABLE");
            if (Long.compareUnsigned(existing.confirmed,durable)>0)
                throw failure("OPENGAUSS_SLOT_AHEAD_OF_JOURNAL");
        }
    }

    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> dependencies) throws Exception {
        try (var wire=replication();var sql=sql()) {
            requireIdentity(wire);
            positions.lsn(captured);
            for (var dependency:dependencies) positions.lsn(dependency);
            if (slot(sql,slot)==null) throw failure("OPENGAUSS_REQUIRED_WAL_UNAVAILABLE");
        }
    }

    @Override public List<TableSchema> discover() throws Exception {
        var found=new LinkedHashMap<Integer,TableSchema>();
        var namespaces=new HashSet<String>();
        try (var sql=sql()) {
            sql.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            sql.setAutoCommit(false);
            try (var publication=sql.prepareStatement("""
                    SELECT puballtables,pubinsert,pubupdate,pubdelete,pubddl,pubtruncate
                    FROM pg_catalog.pg_publication WHERE pubname=?
                    """)) {
                publication.setString(1,options.publication());
                try (var rows=publication.executeQuery()) {
                    if (!rows.next() || rows.getBoolean(1) || !rows.getBoolean(2) || !rows.getBoolean(3)
                            || !rows.getBoolean(4) || !"0".equals(rows.getString(5)) || !rows.getBoolean(6))
                        throw failure("OPENGAUSS_EXPLICIT_PUBLICATION_REQUIRED");
                }
            }
            try (var query=sql.prepareStatement("""
                    SELECT p.schemaname,p.tablename,c.oid::text,c.relkind,c.relreplident,c.relpersistence,c.parttype
                    FROM pg_catalog.pg_publication_tables p JOIN pg_catalog.pg_namespace n ON n.nspname=p.schemaname
                    JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname=p.tablename
                    WHERE p.pubname=? ORDER BY p.schemaname,p.tablename
                    """)) {
                query.setString(1,options.publication());
                try (var rows=query.executeQuery()) {
                    while (rows.next()) {
                        String schema=rows.getString(1),name=rows.getString(2);
                        if (!context.databases().contains(schema) || !"r".equals(rows.getString(4))
                                || !"p".equals(rows.getString(6)) || !"n".equals(rows.getString(7))
                                || !context.tables().isEmpty()
                                && !context.tables().getOrDefault(schema,List.of()).contains(name))
                            throw failure("OPENGAUSS_PUBLICATION_SCOPE_UNSUPPORTED");
                        if (!"f".equals(rows.getString(5))) throw failure("OPENGAUSS_FULL_REPLICA_IDENTITY_REQUIRED");
                        String oid=rows.getString(3);
                        found.put(Integer.parseUnsignedInt(oid),describe(sql,schema,name,oid));
                        namespaces.add(schema);
                    }
                }
            }
            sql.rollback();
        }
        if (found.isEmpty() || !namespaces.equals(new HashSet<>(context.databases()))
                || !context.tables().isEmpty() && found.size()!=context.tables().values().stream().mapToInt(List::size).sum())
            throw failure("OPENGAUSS_PUBLICATION_SCOPE_UNSUPPORTED");
        tables=Map.copyOf(found);
        return new ArrayList<>(found.values());
    }

    private TableSchema describe(Connection connection,String schema,String name,String oid) throws SQLException {
        String id=Codec.sha256(source.clusterId()+"\n"+identity.system+"\n"+source.database()+"\n"+schema+"\n"+name+"\n"+oid);
        return GaussDbTableCatalog.describe(connection,schema,name,oid,TYPE,id);
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        String name="rm_s_"+Codec.sha256(slot+"\n"+table.id).substring(0,28);
        Snapshot snapshot=null;
        boolean created=false;
        Exception failure=null;
        try (var wire=replication()) {
            requireIdentity(wire);
            dropSnapshotSlot(name);
            var cut=createSlot(wire,name);
            created=true;
            snapshot=openSnapshot(table,cut);
        } catch (Exception error) {
            failure=error;
        }
        if (created) try {
            dropSnapshotSlot(name);
        } catch (SQLException cleanup) {
            if (failure==null) failure=cleanup;
            else failure.addSuppressed(cleanup);
        }
        if (failure!=null) {
            if (snapshot!=null) try { snapshot.close(); }
            catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
        return snapshot;
    }

    private Snapshot openSnapshot(TableSchema table,Cut cut) throws Exception {
        var read=sql();
        try {
            read.setReadOnly(true);
            read.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            read.setAutoCommit(false);
            try (var query=read.createStatement()) {
                query.execute("SET TRANSACTION SNAPSHOT '"+cut.snapshot+"'");
                PostgresFamilySql.configureSnapshot(query);
            }
            return PostgresFamilySql.snapshotRows(read,table,positions.at(cut.lsn),true);
        } catch (Exception error) {
            try { read.close(); } catch (SQLException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    private void dropSnapshotSlot(String name) throws SQLException {
        try (var sql=sql()) {
            Slot existing=slot(sql,name);
            if (existing==null) return;
            if (existing.active) throw new SQLTransientConnectionException("OPENGAUSS_SNAPSHOT_SLOT_ACTIVE","08006");
            try (var query=sql.prepareStatement("SELECT pg_catalog.pg_drop_replication_slot(?)")) {
                query.setString(1,name);
                query.execute();
            }
        }
    }

    @Override public Stream stream(SourcePosition captured,Receiver receiver) throws Exception {
        var wire=replication();
        PGReplicationStream replication;
        try {
            requireIdentity(wire);
            long lsn=positions.lsn(captured);
            replication=wire.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical()
                    .withSlotName(slot).withStartPosition(LogSequenceNumber.valueOf(lsn))
                    .withSlotOption("proto_version",1).withSlotOption("publication_names",options.publication())
                    .withStatusInterval(1,TimeUnit.SECONDS).start();
            validateFailover(captured,List.of());
        } catch (Exception error) {
            try { wire.close(); } catch (SQLException close) { error.addSuppressed(close); }
            throw error;
        }
        return new Capture(wire,replication,receiver,captured);
    }

    private final class Capture implements Stream {
        private final Connection connection;
        private final PGReplicationStream replication;
        private final Receiver receiver;
        private final PgOutput decoder;
        private final AtomicReference<Exception> failure=new AtomicReference<>();
        private final Thread reader;
        private volatile boolean closing;

        Capture(Connection connection,PGReplicationStream replication,Receiver receiver,SourcePosition captured) {
            this.connection=connection;
            this.replication=replication;
            this.receiver=receiver;
            decoder=new PgOutput(positions,generation,context.maximumRows(),tables,positions.lsn(captured));
            reader=new Thread(this::read,"rivomesh-opengauss-capture");
            reader.setDaemon(true);
            reader.start();
        }

        private void read() {
            try {
                while (!closing) {
                    ByteBuffer packet;
                    try { packet=replication.readPending(); }
                    catch (Exception error) { throw new PipelineFailure(PipelineFailure.Phase.SOURCE_READ,error); }
                    if (packet==null) {
                        if (replication.isClosed()) throw new PipelineFailure(PipelineFailure.Phase.SOURCE_READ,
                                new IOException("OPENGAUSS_REPLICATION_DISCONNECTED"));
                        Thread.sleep(20);
                        continue;
                    }
                    SourceTransaction transaction;
                    try { transaction=decoder.accept(packet); }
                    catch (PipelineFailure error) { throw error; }
                    catch (Exception error) { throw new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE,error); }
                    if (transaction==null) continue;
                    receiver.committed(transaction);
                    decoder.durableAt(transaction.position);
                    var durable=LogSequenceNumber.valueOf(positions.lsn(transaction.position));
                    replication.setFlushedLSN(durable);
                    replication.setAppliedLSN(durable);
                    try { replication.forceUpdateStatus(); }
                    catch (SQLException error) { throw new PipelineFailure(PipelineFailure.Phase.SOURCE_READ,error); }
                }
            } catch (Exception error) {
                if (!closing) failure.compareAndSet(null,error);
            }
        }

        @Override public void check() throws Exception {
            var error=failure.get();
            if (error!=null) throw error;
        }

        @Override public void close() throws Exception {
            closing=true;
            receiver.cancelled();
            try { connection.close(); }
            finally { reader.join(5000); }
        }
    }

    @Override public void requireSeparateDatabase(String driver,String url,String username,String password) throws Exception {
        if (!DRIVER.equals(driver)) return;
        try (var c=context.jdbc().open(driver,url,username,password,Map.of());var query=c.createStatement();
             var row=query.executeQuery("SELECT current_database(),system_identifier::text FROM pg_catalog.pg_control_system()")) {
            if (row.next() && source.database().equals(row.getString(1)) && identity.system.equals(row.getString(2)))
                throw failure("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public boolean includes(SourcePosition baseline,String transaction) { return positions.includes(baseline,transaction); }
    @Override public boolean covers(SourcePosition captured,SourcePosition required) { return positions.covers(captured,required); }
    @Override public void close() {}

    private static IllegalStateException failure(String code) { return new IllegalStateException(code); }
}
