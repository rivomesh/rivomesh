package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcControlDialect;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/** Row-lock/epoch based registry, isolated from per-pipeline data journals. */
final class JdbcControlStore implements ControlStore {
    private final ClusterConfig config;
    private final boolean embedded;
    private final JdbcControlDialect nativeDialect;

    private static final class NativeDialects {
        private static final Map<String, JdbcControlDialect> PROVIDERS = load();

        private static Map<String, JdbcControlDialect> load() {
            var providers = new HashMap<String, JdbcControlDialect>();
            for (var provider : ServiceLoader.load(JdbcControlDialect.class)) {
                ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
                String driver = provider.driver();
                if (driver == null || driver.isBlank())
                    throw new IllegalStateException("CONTROL_DIALECT_DRIVER_REQUIRED");
                if (providers.putIfAbsent(driver, provider) != null)
                    throw new IllegalStateException("CONTROL_DIALECT_DUPLICATE_DRIVER " + driver);
            }
            return Map.copyOf(providers);
        }

        private static JdbcControlDialect find(String driver) {
            var provider = driver == null ? null : PROVIDERS.get(driver);
            if (provider != null) return provider;
            return ControlStoreJdbcDialect.JDBC_DRIVER.equals(driver) ? new ControlStoreJdbcDialect() : null;
        }

        private static JdbcControlDialect require(String driver) {
            var provider = find(driver);
            if (provider == null) throw new IllegalStateException("CONTROL_DIALECT_DRIVER_UNAVAILABLE");
            return provider;
        }
    }

    static boolean acceptsEndpoint(String driver, String url) {
        var storage = EmbeddedStorage.installed();
        if (storage != null && storage.driver().equals(driver)) return storage.acceptsMemoryControl(driver, url);
        var dialect = NativeDialects.find(driver);
        return dialect != null && dialect.acceptsEndpoint(url);
    }

    JdbcControlStore(ClusterConfig config)throws Exception{
        config.validate();this.config=config;
        var storage = EmbeddedStorage.installed();
        embedded = storage != null && storage.acceptsMemoryControl(config.driver, config.url);
        nativeDialect = embedded ? null : NativeDialects.require(config.driver);
        initialize();
    }
    private String q(String name){return nativeDialect==null?"\""+name+"\"":nativeDialect.quote(name);}
    String table(String name){return q(config.namespace)+"."+q("rmc_"+name);}
    Connection connect()throws SQLException{
        String url = config.url;
        if (nativeDialect != null) url = nativeDialect.connectionUrl(url);
        Connection connection=JdbcConnections.open(config.driver,url,config.username,config.password);
        try {
            if (nativeDialect != null) nativeDialect.initializeSession(connection);
            return connection;
        } catch (SQLException | RuntimeException | LinkageError failure) {
            try { connection.close(); } catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
            throw failure;
        }
    }
    static void execute(Connection c,String sql)throws SQLException{try(Statement s=c.createStatement()){s.setQueryTimeout(5);s.execute(sql);}}
    PreparedStatement prepare(Connection c,String sql,Object...args)throws SQLException{
        PreparedStatement p=c.prepareStatement(sql);p.setQueryTimeout(5);for(int i=0;i<args.length;i++)p.setObject(i+1,args[i]);return p;
    }
    int update(Connection c,String sql,Object...args)throws SQLException{try(PreparedStatement p=prepare(c,sql,args)){return p.executeUpdate();}}

    boolean ownerHasArtifact(Connection connection, String owner, String artifact) throws Exception {
        try (var statement = prepare(connection, "SELECT metadata FROM " + table("node") + " WHERE cluster_id=? AND node_id=?",
                config.id, owner); var rows = statement.executeQuery()) {
            return rows.next() && artifact.equals(Model.JSON.readValue(rows.getString(1), Node.class).artifactSha256);
        }
    }
    void requireDurableTaskTable(Connection c,String name)throws SQLException{
        if(embedded)return;
        String table = "rmc_" + name;
        if (nativeDialect.isDurableTable(c, config.namespace, table)) return;
        throw new TaskService.Conflict(MessageRecoveryV1.HISTORY_ORIGIN_CONTROL_TABLE_INVALID);
    }
    long now(Connection c)throws SQLException{
        if (nativeDialect != null) return nativeDialect.nowMillis(c);
        try(PreparedStatement p=prepare(c,"SELECT CURRENT_TIMESTAMP");ResultSet rs=p.executeQuery()){
            rs.next();return rs.getTimestamp(1).getTime();
        }
    }

    void bootstrapLock(Connection c)throws SQLException{
        if(nativeDialect==null)return;
        try { nativeDialect.lockBootstrap(c, config.namespace); }
        catch (JdbcControlDialect.BootstrapUnavailable unavailable) { throw new Unavailable(); }
    }

    String tableSuffix(){return nativeDialect==null?"":nativeDialect.tableSuffix();}
    String payloadType(){return nativeDialect==null?"TEXT":nativeDialect.payloadType();}
    boolean supportsSplitStoreHandoff(){return nativeDialect==null||nativeDialect.supportsSplitStoreHandoff();}

    void checkTables(Connection db, String failureCode, boolean missingIsInvalidEngine, String... names) throws SQLException {
        if(nativeDialect==null)return;
        try { nativeDialect.checkTables(db, config.namespace, List.of(names), missingIsInvalidEngine); }
        catch (JdbcControlDialect.LayoutFailure failure) {
            throw new TaskService.Conflict(failureCode==null?failure.getMessage():failureCode);
        }
    }

    boolean sharesJournalEndpoint(String driver, String url) {
        return nativeDialect != null && nativeDialect.sharesJournalTransaction()
                && config.driver.equals(driver) && config.url.equals(url);
    }
    void index(Connection c,String table,String name,String columns)throws SQLException{
        if(!table.matches("[a-z_]+")||!name.matches("rmc_[a-z_]+")||!columns.matches("[a-z_, ]+"))throw new IllegalArgumentException("CONTROL_INDEX_INVALID");
        if(nativeDialect==null)execute(c,"CREATE INDEX IF NOT EXISTS "+q(name)+" ON "+table(table)+" ("+columns+")");
        else nativeDialect.ensureIndex(c,config.namespace,"rmc_"+table,name,columns);
    }
    private void initialize()throws Exception{
        try(Connection c=connect()){
            bootstrapLock(c);
            execute(c,(nativeDialect==null?"CREATE SCHEMA IF NOT EXISTS ":nativeDialect.namespaceDdl())+q(config.namespace));
            String suffix=tableSuffix();
            execute(c,"CREATE TABLE IF NOT EXISTS "+table("cluster")+" (cluster_id VARCHAR(128) PRIMARY KEY,format_version INTEGER NOT NULL,lease_millis BIGINT NOT NULL,maximum_nodes INTEGER NOT NULL)"+suffix);
            execute(c,"CREATE TABLE IF NOT EXISTS "+table("node")+" (cluster_id VARCHAR(128) NOT NULL,node_id VARCHAR(64) NOT NULL,incarnation VARCHAR(36) NOT NULL,epoch BIGINT NOT NULL,seen_at BIGINT NOT NULL,lease_until BIGINT NOT NULL,lifecycle VARCHAR(16) NOT NULL,metadata TEXT NOT NULL,PRIMARY KEY(cluster_id,node_id))"+suffix);
            execute(c,"CREATE TABLE IF NOT EXISTS "+table("node_task")+" (cluster_id VARCHAR(128) NOT NULL,node_id VARCHAR(64) NOT NULL,node_epoch BIGINT NOT NULL,task_id VARCHAR(128) NOT NULL,observation TEXT NOT NULL,PRIMARY KEY(cluster_id,node_id,task_id))"+suffix);
            checkTables(c,null,false,"rmc_cluster","rmc_node","rmc_node_task");
            try{update(c,"INSERT INTO "+table("cluster")+" (cluster_id,format_version,lease_millis,maximum_nodes) VALUES (?,?,?,?)",config.id,requiredMode(),config.leaseMillis,config.maximumNodes);}
            catch(SQLException duplicate){if(duplicate.getSQLState()==null||!duplicate.getSQLState().startsWith("23"))throw duplicate;}
            c.setAutoCommit(false);cluster(c);c.commit();
        }catch(SQLException failure){throw new Unavailable();}
    }
    void lockAuthorizationMigrationRoster(Connection c) throws Exception {
        cluster(c); // Also taken before a controller can register a new incarnation.
        var expected = Set.copyOf(config.authorizationMigrationNodes);
        String artifact = NodeDirectory.artifact();
        if (expected.isEmpty()) throw new TaskService.Conflict("ACCOUNT_MIGRATION_NODE_LIST_REQUIRED");
        if (!artifact.matches("[0-9a-f]{64}")) throw new TaskService.Conflict("ACCOUNT_MIGRATION_ARTIFACT_REQUIRED");
        var healthy = new HashSet<String>();
        long now = now(c);
        try (var query = prepare(c, "SELECT node_id,metadata FROM " + table("node")
                + " WHERE cluster_id=? AND lifecycle='RUNNING' AND lease_until>? FOR UPDATE", config.id, now);
             var rows = query.executeQuery()) {
            while (rows.next()) {
                String id = rows.getString(1);
                var member = Model.JSON.readValue(rows.getString(2), Node.class);
                if (!expected.contains(id) || !artifact.equals(member.artifactSha256))
                    throw new TaskService.Conflict("ACCOUNT_MIGRATION_MIXED_ARTIFACTS");
                healthy.add(id);
            }
        }
        if (!healthy.equals(expected)) throw new TaskService.Conflict("ACCOUNT_MIGRATION_NODE_UNAVAILABLE");
    }

    private int requiredMode(){return config.recoverySkip?7:config.recoveryCommit?6:config.recoveryReview?5:config.separateExecution?4:config.sharedTasks?3:config.sharedAccess?2:1;}
    private void cluster(Connection c)throws SQLException{
        try(PreparedStatement p=prepare(c,"SELECT format_version,lease_millis,maximum_nodes FROM "+table("cluster")+" WHERE cluster_id=? FOR UPDATE",config.id);ResultSet rs=p.executeQuery()){
            if(!rs.next()||rs.getLong(2)!=config.leaseMillis||rs.getInt(3)!=config.maximumNodes)throw new TaskService.Conflict("CONTROL_STORE_PROTOCOL_MISMATCH");
            int format=rs.getInt(1);
            int required=requiredMode();
            if(format!=required)throw new TaskService.Conflict("CONTROL_STORE_PROTOCOL_MISMATCH");
        }
    }
    private void publish(Connection c,Lease lease,Node node,List<Task> tasks,long now)throws Exception{
        update(c,"UPDATE "+table("node")+" SET seen_at=?,lease_until=?,lifecycle='RUNNING',metadata=? WHERE cluster_id=? AND node_id=? AND incarnation=? AND epoch=?",now,now+config.leaseMillis,Model.JSON.writeValueAsString(node),config.id,lease.nodeId,lease.incarnation,lease.epoch);
        update(c,"DELETE FROM "+table("node_task")+" WHERE cluster_id=? AND node_id=?",config.id,lease.nodeId);
        try(PreparedStatement p=prepare(c,"INSERT INTO "+table("node_task")+" (cluster_id,node_id,node_epoch,task_id,observation) VALUES (?,?,?,?,?)")){
            for(Task task:tasks){p.setString(1,config.id);p.setString(2,lease.nodeId);p.setLong(3,lease.epoch);p.setString(4,task.id);p.setString(5,Model.JSON.writeValueAsString(task));p.addBatch();}if(!tasks.isEmpty())p.executeBatch();
        }
    }
    public Lease register(Node node,List<Task> tasks)throws Exception{
        ControlStore.validateObservations(config,node,tasks);
        try(Connection c=connect()){
            c.setAutoCommit(false);cluster(c);long now=now(c),epoch=1;boolean existing=false;
            try(PreparedStatement p=prepare(c,"SELECT incarnation,epoch,lease_until,lifecycle FROM "+table("node")+" WHERE cluster_id=? AND node_id=? FOR UPDATE",config.id,node.id);ResultSet rs=p.executeQuery()){
                if(rs.next()){
                    existing=true;now=now(c);boolean live=rs.getLong(3)>now&&"RUNNING".equals(rs.getString(4));
                    if(live&&!node.incarnation.equals(rs.getString(1)))throw new TaskService.Conflict("NODE_ID_IN_USE");
                    epoch=rs.getLong(2)+(live?0:1);
                }
            }
            if(config.separateExecution&&!config.executes())try(PreparedStatement p=prepare(c,"SELECT COUNT(*) FROM "+table("task_authority")+" WHERE cluster_id=? AND owner_id=?",config.id,node.id);ResultSet tasksOwned=p.executeQuery()){
                tasksOwned.next();if(tasksOwned.getLong(1)>0)throw new TaskService.Conflict("CONTROLLER_OWNS_TASKS");
            }
            if(!existing){
                try(PreparedStatement p=prepare(c,"SELECT COUNT(*) FROM "+table("node")+" WHERE cluster_id=?",config.id);ResultSet rs=p.executeQuery()){rs.next();if(rs.getInt(1)>=config.maximumNodes)throw new TaskService.Conflict("NODE_CAPACITY_REACHED");}
                update(c,"INSERT INTO "+table("node")+" (cluster_id,node_id,incarnation,epoch,seen_at,lease_until,lifecycle,metadata) VALUES (?,?,?,?,?,?,'RUNNING',?)",config.id,node.id,node.incarnation,epoch,now,now+config.leaseMillis,Model.JSON.writeValueAsString(node));
            }else update(c,"UPDATE "+table("node")+" SET incarnation=?,epoch=? WHERE cluster_id=? AND node_id=?",node.incarnation,epoch,config.id,node.id);
            Lease lease=new Lease(node.id,node.incarnation,epoch);publish(c,lease,node,tasks,now(c));c.commit();return lease;
        }catch(SQLException failure){throw new Unavailable();}
    }
    record LiveLease(long observedUtcMillis,long expiresUtcMillis){}
    private LiveLease fence(Connection c,Lease lease,boolean requireLive)throws SQLException{
        try(PreparedStatement p=prepare(c,"SELECT incarnation,epoch,lease_until,lifecycle FROM "+table("node")+" WHERE cluster_id=? AND node_id=? FOR UPDATE",config.id,lease.nodeId);ResultSet rs=p.executeQuery()){
            if(!rs.next()||!lease.incarnation.equals(rs.getString(1))||lease.epoch!=rs.getLong(2)||!"RUNNING".equals(rs.getString(4)))throw new Fenced();
            if(!requireLive)return null;
            long observed=now(c),expires=rs.getLong(3);
            if(expires<=observed)throw new Expired();
            return new LiveLease(observed,expires);
        }
    }
    LiveLease requireLiveOwnLease(Connection c,Lease lease)throws SQLException{
        if(lease==null||!config.nodeId.equals(lease.nodeId))throw new Fenced();
        return fence(c,lease,true);
    }
    void requireExecutionRole(Connection c,String node)throws Exception{
        try(PreparedStatement p=prepare(c,"SELECT metadata FROM "+table("node")+" WHERE cluster_id=? AND node_id=? FOR UPDATE",config.id,node);ResultSet r=p.executeQuery()){
            if(!r.next()||!Model.JSON.readValue(r.getString(1),Node.class).executes())throw new TaskService.Conflict("OWNER_ROLE_REQUIRED");
        }
    }
    public void heartbeat(Lease lease,Node node,List<Task> tasks)throws Exception{
        ControlStore.validateObservations(config,node,tasks);if(!node.id.equals(lease.nodeId)||!node.incarnation.equals(lease.incarnation))throw new Fenced();
        try(Connection c=connect()){c.setAutoCommit(false);fence(c,lease,true);publish(c,lease,node,tasks,now(c));c.commit();}catch(SQLException failure){throw new Unavailable();}
    }
    public void stopped(Lease lease)throws Exception{
        try(Connection c=connect()){c.setAutoCommit(false);long now=now(c);fence(c,lease,false);update(c,"UPDATE "+table("node")+" SET lifecycle='STOPPED',seen_at=?,lease_until=? WHERE cluster_id=? AND node_id=?",now,now,config.id,lease.nodeId);c.commit();}catch(SQLException failure){throw new Unavailable();}
    }
    public Map<String,Object> page(String after,int limit)throws Exception{
        if(after==null||!after.isEmpty()&&!after.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")||limit<1||limit>50)throw new IllegalArgumentException("NODE_CURSOR_INVALID");
        try(Connection c=connect()){
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);c.setAutoCommit(false);long now=now(c);List<Map<String,Object>> nodes=new ArrayList<>();
            try(PreparedStatement p=prepare(c,"SELECT node_id,epoch,seen_at,lease_until,lifecycle,metadata FROM "+table("node")+" WHERE cluster_id=? AND node_id>? ORDER BY node_id LIMIT ?",config.id,after,limit+1);ResultSet rs=p.executeQuery()){
                while(rs.next()){
                    Node node=Model.JSON.readValue(rs.getString(6),Node.class);Map<String,Object> row=new LinkedHashMap<>();row.put("id",rs.getString(1));row.put("epoch",rs.getLong(2));row.put("lastHeartbeat",Instant.ofEpochMilli(rs.getLong(3)).toString());row.put("leaseExpiresAt",Instant.ofEpochMilli(rs.getLong(4)).toString());
                    row.put("state","STOPPED".equals(rs.getString(5))?"STOPPED":rs.getLong(4)<=now?"STALE":"HEALTHY");row.put("version",node.version);row.put("artifactSha256",node.artifactSha256);row.put("jvm",node.jvm);row.put("architecture",node.architecture);row.put("processors",node.processors);row.put("heapBytes",node.heapBytes);row.put("taskCapacity",node.taskCapacity);row.put("runningCapacity",node.runningCapacity);row.put("role",node.roleName());row.put("advertiseUrl",node.advertiseUrl);nodes.add(row);
                }
            }
            boolean more=nodes.size()>limit;if(more)nodes.remove(nodes.size()-1);
            for(Map<String,Object> node:nodes){List<Task> tasks=new ArrayList<>();try(PreparedStatement p=prepare(c,"SELECT observation FROM "+table("node_task")+" WHERE cluster_id=? AND node_id=? AND node_epoch=? ORDER BY task_id LIMIT 201",config.id,node.get("id"),node.get("epoch"));ResultSet rs=p.executeQuery()){while(rs.next())tasks.add(Model.JSON.readValue(rs.getString(1),Task.class));}if(tasks.size()>200)throw new IllegalStateException("NODE_OBSERVATION_INVALID");node.put("tasks",tasks);}
            Map<String,Object> result=new LinkedHashMap<>();result.put("clusterId",config.id);result.put("mode","SHARED_REGISTRY");result.put("observedAt",Instant.ofEpochMilli(now).toString());result.put("nodes",nodes);result.put("next",more?nodes.get(nodes.size()-1).get("id"):null);result.put("taskControlScope","LOCAL");c.commit();return result;
        }catch(SQLException failure){throw new Unavailable();}
    }
    public void close(){}
}
