package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleDate;
import io.github.rivomesh.PostgresDate;
import io.github.rivomesh.PostgresClock;
import io.github.rivomesh.PostgresTimestamp;
import io.github.rivomesh.PipelineValidationBarrier;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.recovery.UniqueRestoreOperation;
import io.github.rivomesh.repair.*;
import io.github.rivomesh.validation.ValidationStore;
import java.nio.file.Path;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;

/** Transactional targets. Every business write shares a local row lock and commit with its checkpoint. */
public final class JdbcSink implements SinkAdapter {
    public static final String DEFAULT_METADATA_NAMESPACE = "sync_meta";
    public enum UniquePolicy { PRESERVE,DOWNGRADE_BUSINESS }
    public static final String ROW_ID="_rivomesh_row_id";
    public static final class Settings {
        public String id,pipelineId,generation,fingerprint,driver,url,username="",password="",metadataSchema=DEFAULT_METADATA_NAMESPACE;
        public TargetProduct product;
        public JdbcTargets.Policy jdbcPolicy;
        public java.nio.file.Path dmJournalDirectory;
        public String dmJournalNamespace;
        public boolean acknowledgeTextConversions,postgresExistingForeignKeys,incrementalOnly;
        public boolean reuseBusinessStructure;
        public UniquePolicy uniquePolicy=UniquePolicy.DOWNGRADE_BUSINESS;
        public Map<String,String> databases=new TreeMap<>();
        public List<TableRouting.Rule> tableRoutes=List.of();
        public boolean explicitTablesOnly;
        public TableRouting routing(){return new TableRouting(databases,tableRoutes,explicitTablesOnly,product,metadataSchema);}
    }
    private final Settings settings;
    private final TableRouting routing;
    private final boolean openGauss;
    private final Map<String,TableSchema> schemas=new HashMap<>();
    private Connection anchor;
    private DmTargetLayoutCertificate.Marker dmLayout;
    private boolean dmFreshLayout;
    private Gbase8sProfile.ReceiptLayout gbase8sLayout;
    private GaussLegacyTargetLayout.Selection gaussLegacyLayout;
    private OceanBaseTargetLayout.Layout oceanBaseLayout;
    private boolean skipAware;
    private enum OpenMode { INITIALIZE, EXISTING, RECOVERY, DETACHED }
    public JdbcSink(Settings s)throws Exception{this(s,OpenMode.INITIALIZE);}
    /** Administrative reads/fences must never recreate lost target metadata. */
    public static JdbcSink existing(Settings s)throws Exception{return new JdbcSink(s,OpenMode.EXISTING);}
    public static PostgresAdoptionRead adoptionRead(Settings s,long maximumMillis)throws Exception{
        if(s.product!=TargetProduct.POSTGRESQL)throw new IllegalArgumentException("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");
        if(s.routing().configured())throw new IllegalArgumentException("TABLE_ROUTING_ADOPTION_UNSUPPORTED");
        JdbcSink sink=new JdbcSink(s,OpenMode.DETACHED);
        return new PostgresAdoptionRead(sink,s,sink.connect(),maximumMillis);
    }
    public static PostgresExistingAdoption adoptionBootstrap(Settings s, JdbcJournal journal, long maximumMillis)throws Exception{
        if(s.product!=TargetProduct.POSTGRESQL)throw new IllegalArgumentException("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");
        if(s.routing().configured())throw new IllegalArgumentException("TABLE_ROUTING_ADOPTION_UNSUPPORTED");
        JdbcSink sink=new JdbcSink(s,OpenMode.DETACHED);
        return new PostgresExistingAdoption(sink,s,sink.connect(),journal,maximumMillis);
    }
    private JdbcSink(Settings s,OpenMode mode)throws Exception{
        if(s==null||s.product==null||s.uniquePolicy==null||s.fingerprint==null||s.fingerprint.length()!=64||s.generation==null||s.generation.isEmpty()
                ||s.generation.length()>128||s.driver==null||s.url==null||s.databases==null||s.databases.isEmpty())throw new IllegalArgumentException("SINK_CONFIG_INVALID");
        for(String id:Arrays.asList(s.id,s.pipelineId))if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))throw new IllegalArgumentException("SINK_ID_INVALID");
        settings=s;q(s.metadataSchema);Set<String> destinations=new HashSet<>();
        if(gbase8s()&&(s.databases.size()!=1||!s.databases.containsValue(s.metadataSchema)))
            throw new IllegalArgumentException("GBASE8S_ONE_LOGGED_DATABASE_REQUIRED");
        for(Map.Entry<String,String> entry:s.databases.entrySet())if(entry.getKey()==null||entry.getKey().isEmpty()||q(entry.getValue())==null||(!gbase8s()&&entry.getValue().equalsIgnoreCase(s.metadataSchema))||!destinations.add(entry.getValue().toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("SINK_MAPPING_COLLISION");
        routing=s.routing();
        if(mode==OpenMode.DETACHED){openGauss=false;return;}
        anchor=connect();
        try {
            String product=anchor.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
            if (!(s.product.mysqlDialect() && (product.contains("mysql") || product.contains("oceanbase") || s.product.mysqlVariant())
                    || (s.product==TargetProduct.POSTGRESQL || s.product.mppPostgres()) && product.contains("postgresql")
                    || s.product.gaussFamily() && (product.contains("gauss") || product.contains("postgresql"))
                    || sqlServer() && SqlServerSinkProfile.product(anchor)
                    || oracle() && OracleSinkProfile.product(anchor)
                    || s.product==TargetProduct.GBASE_8C && product.equals("gbase8c")
                    || gbase8s() && Gbase8sProfile.product(anchor)
                    || s.product==TargetProduct.KINGBASE && product.contains("kingbase")
                    || dm() && product.equals("dm dbms")
                    || db2() && Db2Profile.product(anchor)
                    || s.product==TargetProduct.H2 && product.contains("h2")))
                throw new IllegalArgumentException("SINK_PRODUCT_MISMATCH");
            openGauss=s.product==TargetProduct.OPENGAUSS
                    ||s.product==TargetProduct.GAUSS && PostgresTargetObjectMigration.openGauss(anchor);
            if(s.incrementalOnly&&s.product==TargetProduct.GAUSS&&!openGauss)throw openGaussBaselineRequired();
            if(s.incrementalOnly&&oceanBase())requireOceanBaseBaseline(anchor);
            if(s.product==TargetProduct.GAUSSDB || s.product==TargetProduct.GAUSS&&!openGauss)
                gaussLegacyLayout=GaussLegacyTargetLayout.select(anchor,s);
            if (dm()) {
                dmLayout=DmTargetLayoutCertificate.writerLayout(anchor,s,routing.namespaces());
                if (dmLayout==null) dmFreshLayout=DmTargetFreshLayout.select(anchor,s,routing.namespaces());
            }
            if (gbase8s()) gbase8sLayout=Gbase8sProfile.receiptLayout(anchor,s);
            if (oceanBase()) oceanBaseLayout=observeOceanBaseLayout(anchor,s,mode!=OpenMode.INITIALIZE);
            else requireCurrentLayout(anchor);
            if (mode==OpenMode.INITIALIZE&&dmLayout==null) {
                initialize();
                if (gaussLegacyLayout!=null) requireCurrentLayout(anchor);
            }
            skipAware=skipColumns(anchor,mode==OpenMode.RECOVERY)==2;
            if (mode!=OpenMode.INITIALIZE||dmLayout!=null) try (RepairConnectionGuard guard=new RepairConnectionGuard(anchor,30000)) {
                validateMetadata(anchor);
                anchor.setAutoCommit(false);
                boundRecoveryLocks(anchor);
                locked(anchor,null);
                guard.verify();
                anchor.rollback();
            }
        } catch (Exception failure) {
            try { anchor.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }
    private Connection connect()throws SQLException{
        Connection c=JdbcConnections.open(settings.driver,settings.url,settings.username,settings.password);
        try{
            if (settings.jdbcPolicy != null && JdbcTargets.external(settings.jdbcPolicy.entry().profile().product()))
                settings.jdbcPolicy.entry().provider().inspect(c);
            if (settings.product.mysqlVariant()) {
                MysqlVariantProfile.verify(c, settings.product);
                MysqlVariantProfile.configureWriter(c, settings.product);
            }
            if(settings.product.explicitGaussProduct())GaussTargetProfile.requireWritable(c,settings.product);
            if(gaussLegacyLayout!=null)GaussLegacyTargetLayout.requireEngine(c,gaussLegacyLayout);
            if(settings.product==TargetProduct.OCEANBASE)OceanBaseProfile.check(c);
            if(settings.product==TargetProduct.KINGBASE)KingbaseProfile.check(c);
            if(settings.product==TargetProduct.GBASE_8C)Gbase8cProfile.check(c);
            if(settings.product.mppPostgres())AnalyticalJdbcProfile.configureWriter(c,settings.product);
            if(dm()){
                DmProfile.check(c);
                if(dmLayout!=null&&!dmLayout.equals(DmTargetLayoutCertificate.writerLayout(c,settings,routing.namespaces())))
                    throw new IllegalStateException("DM_TARGET_MIGRATION_CERTIFICATE_CHANGED");
            }
            if(oracle())OracleSinkProfile.check(c);
            if(db2())Db2Profile.check(c);
            if(sqlServer())SqlServerSinkProfile.check(c);
            if(gbase8s())Gbase8sProfile.check(c,settings.metadataSchema);
            return c;
        }
        catch(SQLException|RuntimeException failure){try{c.close();}catch(SQLException close){failure.addSuppressed(close);}throw failure;}
    }
    boolean maskedLogin(Throwable failure){
        return JdbcConnections.maskedSqlServerLogin(settings.driver,failure);
    }
    boolean databaseRetry(){
        return JdbcConnections.retrySqlServerDatabase(settings.driver,settings.url,settings.username,settings.password);
    }
    private boolean sqlServer(){return settings.product==TargetProduct.SQLSERVER;}
    private boolean oracle(){return settings.product==TargetProduct.ORACLE;}
    private boolean db2(){return settings.product==TargetProduct.IBM_DB2;}
    private boolean dm(){return settings.product==TargetProduct.DM;}
    private boolean oceanBase(){return settings.product==TargetProduct.OCEANBASE;}
    private boolean gbase8s(){return settings.product==TargetProduct.GBASE_8S;}
    private boolean shouldCreate(Connection c,String schema,String table)throws SQLException{if(db2())return !Db2Profile.tableExists(c,schema,table);return sqlServer()?!SqlServerSinkProfile.tableExists(c,schema,table):oracle()?!OracleSinkProfile.tableExists(c,schema,table):gbase8s()?!Gbase8sProfile.tableExists(c,table):dm()?!DmProfile.tableExists(c,schema,table):settings.product!=TargetProduct.OCEANBASE||!OceanBaseProfile.tableExists(c,schema,table);}
    private boolean mysql(){return settings.product.mysqlDialect();}
    private String q(String name){
        if(name==null||name.isEmpty()||name.indexOf('\0')>=0||name.getBytes(StandardCharsets.UTF_8).length>(mysql()?64:63))throw new IllegalArgumentException("TARGET_IDENTIFIER_INVALID");
        return mysql()?"`"+name.replace("`","``")+"`":"\""+name.replace("\"","\"\"")+"\"";
    }
    static String metadataName(Settings settings, String name) {
        return switch (settings.product) {
            case POSTGRESQL, KINGBASE, GBASE_8C, GREENPLUM, CLOUDBERRY -> PostgresTargetObjectMigration.name(name);
            case MYSQL, POLARDB, MARIADB, PERCONA_SERVER, TIDB -> MysqlTargetObjectMigration.name(name);
            case SQLSERVER -> SqlServerTargetObjectMigration.name(name);
            case ORACLE -> OracleTargetObjectMigration.name(name);
            case IBM_DB2 -> "rm_sink_" + name;
            default -> "rm3_sink_" + name;
        };
    }
    private String metadataName(String name) {
        if (dmLayout!=null || dmFreshLayout) return "rm_sink_"+name;
        if (gbase8sLayout!=null) return gbase8sLayout.receiptName(name);
        if (gaussLegacyLayout!=null) return gaussLegacyLayout.receiptName(name);
        if (oceanBaseLayout!=null) return oceanBaseLayout.receipt(name);
        return openGauss ? PostgresTargetObjectMigration.name(name) : metadataName(settings, name);
    }
    private String metadata(String name){return q(settings.metadataSchema)+"."+q(metadataName(name));}

    private String ownershipTable() {
        if (gbase8sLayout!=null) return gbase8sLayout.ownershipTable();
        if (gaussLegacyLayout!=null) return gaussLegacyLayout.ownershipTable();
        if (oceanBaseLayout!=null) return oceanBaseLayout.ownership();
        return dmLayout!=null || dmFreshLayout || usesPostgresReceiptLayout() || settings.product == TargetProduct.MYSQL || settings.product.mysqlVariant() || sqlServer() || oracle() || db2()
                ? TargetOwnership.CURRENT_TABLE : TargetOwnership.TABLE;
    }
    private boolean usesPostgresReceiptLayout() {
        return settings.product == TargetProduct.POSTGRESQL || settings.product == TargetProduct.KINGBASE
                || settings.product == TargetProduct.GBASE_8C || settings.product.mppPostgres() || openGauss;
    }
    private boolean usesGaussCatalog(){
        return openGauss || settings.product==TargetProduct.GBASE_8C;
    }
    boolean retryableTargetFailure(Throwable failure) {
        return settings.product==TargetProduct.OCEANBASE&&OceanBaseProfile.retryable(failure);
    }
    private void requireCurrentLayout(Connection connection) throws SQLException {
        if (dmLayout!=null) DmTargetLayoutCertificate.requireExactCurrent(connection,dmLayout.sealed());
        else if (dm()) {
            if (dmFreshLayout!=DmTargetFreshLayout.select(connection,settings,routing.namespaces()))
                throw new IllegalStateException("DM_TARGET_LAYOUT_REVIEW_REQUIRED");
        }
        else if (gbase8s()) Gbase8sProfile.requireReceiptLayout(connection,settings,gbase8sLayout);
        else if (gaussLegacyLayout!=null) gaussLegacyLayout=GaussLegacyTargetLayout.require(connection,settings,gaussLegacyLayout);
        else if (oceanBaseLayout!=null) {
            if (observeOceanBaseLayout(connection,settings,false)!=oceanBaseLayout)
                throw new IllegalStateException("OCEANBASE_TARGET_LAYOUT_CHANGED");
        }
        else if (settings.jdbcPolicy != null)
            settings.jdbcPolicy.entry().provider().checkReceiptLayout(connection, settings.metadataSchema);
        else requireCurrentLayout(connection,settings.product,settings.metadataSchema,routing.namespaces(),openGauss);
    }
    private static OceanBaseTargetLayout.Layout observeOceanBaseLayout(Connection connection, Settings settings,
                                                                      boolean existingOnly) throws SQLException {
        return OceanBaseTargetLayout.select(connection,settings.metadataSchema,settings.routing().namespaces(),
                settings.pipelineId,settings.id,existingOnly);
    }
    public static void requireOpenGaussBaseline(Connection connection)throws SQLException{
        if(!PostgresTargetObjectMigration.openGauss(connection))throw openGaussBaselineRequired();
    }

    public static void requireOceanBaseBaseline(Connection connection)throws Exception {
        OceanBaseExistingBaseline.requireProfile(connection);
    }

    public static void requireOracleBaseline(Connection connection)throws Exception {
        OracleExistingBaseline.requireServer(connection);
    }

    public static void requireDmBaseline(Connection connection)throws Exception {
        DmExistingBaseline.requireServer(connection);
    }

    private static IllegalArgumentException openGaussBaselineRequired(){
        return new IllegalArgumentException("TARGET_BASELINE_OPENGAUSS_REQUIRED");
    }

    /** Read the same physical receipt layout that the Worker would use before it initializes a target. */
    public static void checkReceiptLayout(Connection connection, TargetProduct product, String metadata,
                                          TableRouting routing) throws SQLException {
        if (product != null && product.explicitGaussProduct()) GaussTargetProfile.requireWritable(connection, product);
        boolean openGauss = product == TargetProduct.OPENGAUSS
                || product == TargetProduct.GAUSS && PostgresTargetObjectMigration.openGauss(connection);
        requireCurrentLayout(connection,product,metadata,routing.namespaces(),openGauss);
    }
    public static void checkReceiptLayout(Connection connection, Settings settings) throws SQLException {
        if (settings.product==TargetProduct.DM) {
            var destinations=settings.routing().namespaces();
            if (DmTargetLayoutCertificate.writerLayout(connection,settings,destinations)==null)
                DmTargetFreshLayout.select(connection,settings,destinations);
            return;
        }
        if (settings.product==TargetProduct.GBASE_8S) {
            Gbase8sProfile.receiptLayout(connection,settings);
            return;
        }
        if (settings.product==TargetProduct.OCEANBASE) {
            observeOceanBaseLayout(connection,settings,false);
            return;
        }
        if (settings.product==TargetProduct.GAUSSDB
                || settings.product==TargetProduct.GAUSS&&!PostgresTargetObjectMigration.openGauss(connection)) {
            GaussLegacyTargetLayout.select(connection,settings);
            return;
        }
        if (settings.jdbcPolicy != null) {
            settings.jdbcPolicy.entry().provider().checkReceiptLayout(connection, settings.metadataSchema);
            return;
        }
        checkReceiptLayout(connection,settings.product,settings.metadataSchema,settings.routing());
    }

    /** Check business shape against a saved connection without provisioning receipts or claiming ownership. */
    public static void checkExistingBusinessStructure(Connection connection, Settings settings,
                                                       Collection<TableSchema> tables) throws Exception {
        if (!settings.reuseBusinessStructure) return;
        try (var sink = new JdbcSink(settings, OpenMode.DETACHED);
             var guard = new RepairConnectionGuard(connection, 5000)) {
            for (var table : tables) {
                if (!sink.includes(table)) continue;
                guard.verify();
                if (!sink.exists(connection, table)) throw new IllegalStateException("TARGET_EXISTING_STRUCTURE_REQUIRED");
                sink.validateShape(connection, table, null, settings.postgresExistingForeignKeys);
            }
        }
    }

    private static void requireCurrentLayout(Connection connection, TargetProduct product, String metadata,
                                             Set<String> namespaces, boolean openGauss) throws SQLException {
        if (product == TargetProduct.POSTGRESQL || product == TargetProduct.KINGBASE || product == TargetProduct.GBASE_8C || product.mppPostgres() || openGauss) {
            PostgresTargetObjectMigration.requireCurrentLayout(connection,metadata);
            for (String schema : namespaces) {
                if (product.mppPostgres()) TargetOwnership.requireMppLayout(connection, schema);
                else TargetOwnership.requirePostgresLayout(connection,schema,openGauss || product == TargetProduct.GBASE_8C);
            }
        } else if (product == TargetProduct.MYSQL || product.mysqlVariant()) {
            MysqlTargetObjectMigration.requireCurrentLayout(connection,metadata,namespaces);
        } else if (product == TargetProduct.OCEANBASE) {
            OceanBaseTargetLayout.select(connection,metadata,namespaces,null,null,false);
        } else if (product == TargetProduct.SQLSERVER) {
            SqlServerTargetObjectMigration.requireCurrentLayout(connection,metadata,namespaces);
        } else if (product == TargetProduct.ORACLE) {
            OracleTargetObjectMigration.requireCurrentLayout(connection,metadata,namespaces);
        } else if (product == TargetProduct.DM) {
            DmTargetLayoutAdmission.requireWriterLayout(connection,metadata,namespaces);
        } else if (product == TargetProduct.GBASE_8S) {
            Gbase8sProfile.requireCurrentLayout(connection);
        }
    }
    private void requireCurrentOwnership(Connection connection,String schema)throws SQLException{
        if(settings.product.mppPostgres())TargetOwnership.requireMppLayout(connection,schema);
        else if(usesPostgresReceiptLayout())TargetOwnership.requirePostgresLayout(connection,schema,usesGaussCatalog());
        else if(settings.product==TargetProduct.MYSQL||settings.product.mysqlVariant())MysqlTargetObjectMigration.requireCurrentOwnership(connection,schema);
        else if(sqlServer())SqlServerTargetObjectMigration.requireCurrentOwnership(connection,schema);
        else if(oracle())OracleTargetObjectMigration.requireCurrentOwnership(connection,schema);
        else if(gbase8s())Gbase8sProfile.requireReceiptLayout(connection,settings,gbase8sLayout);
        else if(gaussLegacyLayout!=null)GaussLegacyTargetLayout.requireOwnership(connection,schema,gaussLegacyLayout);
        else if(oceanBaseLayout!=null)OceanBaseTargetLayout.requireOwnership(connection,schema,oceanBaseLayout);
        else if(dm()) {
            if (dmFreshLayout) DmTargetFreshLayout.requireOwnership(connection,schema);
            else if (dmLayout==null) DmTargetLayoutAdmission.requireOwnershipLayout(connection,schema);
            else if (!dmLayout.sealed().plan().scope().businessSchema().equals(schema))
                throw new IllegalStateException("DM_TARGET_MIGRATION_CERTIFICATE_SCOPE_MISMATCH");
        }
    }
    private TableRouting.Destination route(TableSchema table){
        TableRouting.Destination destination=routing.resolve(table);
        if(destination==null)throw new IllegalArgumentException("DATABASE_MAPPING_MISSING");
        return destination;
    }
    private String destination(TableSchema table){return route(table).namespace();}
    private String targetName(TableSchema table){return route(table).table();}
    private String table(TableSchema table){
        TableRouting.Destination destination=route(table);
        return q(destination.namespace())+"."+q(destination.table());
    }
    private static int sql(Connection c,String query,Object... args)throws SQLException{
        try(PreparedStatement p=c.prepareStatement(query)){for(int i=0;i<args.length;i++)p.setObject(i+1,args[i]);return p.executeUpdate();}
    }
    @FunctionalInterface
    private interface TransactionWork<T> {
        T run() throws Exception;
    }

    private static <T> T inTransaction(Connection c, TransactionWork<T> work) throws Exception {
        c.setAutoCommit(false);
        try {
            T result = work.run();
            c.commit();
            return result;
        } catch (Exception | Error failure) {
            // GBase 8s can commit earlier statements when JDBC closes an active transaction.
            try { c.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            throw failure;
        }
    }

    private void ddl(Connection c,String query)throws SQLException{
        if(dm()||oracle()||sqlServer()||db2())query=query.replaceFirst("^CREATE TABLE IF NOT EXISTS ","CREATE TABLE ");
        if(gbase8s()&&query.startsWith("CREATE TABLE IF NOT EXISTS "))query+=" LOCK MODE ROW";
        try(Statement st=c.createStatement()){st.execute(query);}
        catch(SQLException e){if((oracle()&&e.getErrorCode()==955||sqlServer()&&e.getErrorCode()==2714))throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY","40001",e);if(dm()&&e.getErrorCode()==-2124&&!query.startsWith("CREATE INDEX ")&&!query.startsWith("CREATE UNIQUE INDEX "))throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY","40001",e);if(Arrays.asList("42P06","42P07","42710","23505").contains(e.getSQLState())){if(c.getAutoCommit())return;throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY","40001",e);}throw e;}
    }
    private void createNamespace(Connection c,String name)throws SQLException{
        if(db2()){
            if(!Db2Profile.schemaExists(c,name))ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(sqlServer()){
            if(!SqlServerSinkProfile.schemaExists(c,name))ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(oracle()){OracleSinkProfile.requireSchema(c,name);return;}
        if(gbase8s())return; // The one connected database is provisioned by its operator.
        if(dm()){
            if(!DmProfile.schemaExists(c,name))ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(settings.product.gaussFamily() || settings.product.mppPostgres()){
            // Greenplum 6 and Huawei GaussDB need an explicit catalog check before CREATE SCHEMA.
            try(PreparedStatement query=c.prepareStatement("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=?")){
                query.setString(1,name);
                try(ResultSet rows=query.executeQuery()){if(rows.next())return;}
            }
            ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(settings.product==TargetProduct.OCEANBASE&&OceanBaseProfile.databaseExists(c,name))return;
        ddl(c,(mysql()?"CREATE DATABASE IF NOT EXISTS ":"CREATE SCHEMA IF NOT EXISTS ")+q(name));
    }
    private void initialize()throws Exception{
        try(Connection c=connect()){
            createMetadata(c);
            c.setAutoCommit(false);
            try{sql(c,"INSERT INTO "+metadata("job")+" (pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq) VALUES (?,?,?,?,0,0)",settings.pipelineId,settings.id,settings.fingerprint,settings.generation);c.commit();}
            catch(SQLException e){c.rollback();if(!"23505".equals(e.getSQLState())&&e.getErrorCode()!=1062&&!(dm()&&DmProfile.unique(e))&&!(gbase8s()&&Gbase8sProfile.unique(e))&&!(oracle()&&e.getErrorCode()==1)&&!(sqlServer()&&(e.getErrorCode()==2627||e.getErrorCode()==2601)))throw e;}
            locked(c,null);c.rollback();
        }
    }
    void createMetadata(Connection c)throws Exception{
        requireCurrentLayout(c);
        createNamespace(c,settings.metadataSchema);
        if(shouldCreate(c,settings.metadataSchema,metadataName("job")))ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("job")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch "+receiptLong()+" NOT NULL,stream_seq "+receiptLong()+" NOT NULL,transaction_id "+(gbase8s()?"LVARCHAR":"VARCHAR")+"(512),transaction_hash VARCHAR(64)"+(dmFreshLayout?DmTargetFreshLayout.ORIGIN_COLUMN:"")+",PRIMARY KEY(pipeline_id,subscription_id))"+(mysql()?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin":""));
        if(shouldCreate(c,settings.metadataSchema,metadataName("table")))ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("table")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),snapshot_state VARCHAR(16),next_part INTEGER NOT NULL,row_count "+receiptLong()+" NOT NULL,last_part_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id))"+(mysql()?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin":""));
        validateMetadata(c);
    }
    private String receiptLong(){return oracle()?"NUMBER(19,0)":"BIGINT";}
    private void validateMetadata(Connection c)throws SQLException{
            if(oracle()){
                OracleSinkProfile.checkDependencies(c,settings.metadataSchema,metadataName("job"));
                OracleSinkProfile.checkDependencies(c,settings.metadataSchema,metadataName("table"));
            }
            if(gbase8s()){
                Gbase8sProfile.requireControlTable(c,metadataName("job"),List.of("pipeline_id","subscription_id"));
                Gbase8sProfile.requireControlTable(c,metadataName("table"),List.of("pipeline_id","subscription_id","table_id"));
            }
            if(mysql())try(PreparedStatement p=c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?,?)")){
                p.setString(1,settings.metadataSchema);p.setString(2,metadataName("job"));p.setString(3,metadataName("table"));try(ResultSet rs=p.executeQuery()){int count=0;while(rs.next()){count++;if(!"InnoDB".equalsIgnoreCase(rs.getString(1)))throw new IllegalStateException("SINK_METADATA_ENGINE_NOT_TRANSACTIONAL");}if(count!=2)throw new IllegalStateException("SINK_METADATA_TABLES_MISSING");}
            }
    }
    static JdbcSink forSkipRecovery(Settings settings)throws Exception{
        if(settings.product!=TargetProduct.POSTGRESQL&&settings.product!=TargetProduct.MYSQL&&settings.product!=TargetProduct.H2)throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
        return new JdbcSink(settings,OpenMode.RECOVERY);
    }
    private int skipColumns(Connection c,boolean incompleteRecovery)throws SQLException{
        Set<String> found=skipColumnNames(c);if(found.size()==1&&!incompleteRecovery)throw new IllegalStateException("SINK_RECOVERY_METADATA_INCOMPLETE");return found.size();
    }
    private Set<String> skipColumnNames(Connection c)throws SQLException{
        Set<String> found=new HashSet<>();
        if(settings.product!=TargetProduct.POSTGRESQL&&settings.product!=TargetProduct.MYSQL&&settings.product!=TargetProduct.H2)return found;
        boolean lower=mysql()&&c.getMetaData().storesLowerCaseIdentifiers();
        try(ResultSet columns=c.getMetaData().getColumns(mysql()?settings.metadataSchema:c.getCatalog(),mysql()?null:settings.metadataSchema,metadataName("job"),null)){
            while(columns.next()){
                String schema=columns.getString(mysql()?"TABLE_CAT":"TABLE_SCHEM"),table=columns.getString("TABLE_NAME"),name=columns.getString("COLUMN_NAME");
                if(!(lower?settings.metadataSchema.equalsIgnoreCase(schema):settings.metadataSchema.equals(schema))||!(lower?metadataName("job").equalsIgnoreCase(table):metadataName("job").equals(table)))continue;
                if(Arrays.asList("skip_operation","skip_hash").contains(name))found.add(name);
            }
        }return found;
    }
    private String lockedTable(String table){return sqlServer()?table+" WITH (UPDLOCK,HOLDLOCK)":table;}
    private String forUpdate(){return sqlServer()?"":db2()?Db2Profile.UPDATE_LOCK:" FOR UPDATE";}
    private Checkpoint locked(Connection c,Long epoch)throws Exception{
        return readCheckpoint(c,epoch,true);
    }
    private Checkpoint readCheckpoint(Connection c,Long epoch,boolean lock)throws Exception{
        // Retain an exclusive row lock after closing the native read cursor.
        if(lock&&gbase8s()&&sql(c,"UPDATE "+metadata("job")+" SET epoch=epoch WHERE pipeline_id=? AND subscription_id=?",
                settings.pipelineId,settings.id)!=1)throw new IllegalStateException("SINK_IDENTITY_MISMATCH");
        String job=metadata("job");
        try(PreparedStatement p=c.prepareStatement("SELECT fingerprint,generation,epoch,stream_seq,transaction_id,transaction_hash"+(skipAware?","+q("skip_operation")+","+q("skip_hash"):"")+" FROM "+(lock?lockedTable(job):job)+" WHERE pipeline_id=? AND subscription_id=?"+(lock?forUpdate():""))){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);try(ResultSet rs=p.executeQuery()){
                if(!rs.next()||!settings.fingerprint.equals(rs.getString(1))||!settings.generation.equals(rs.getString(2)))throw new IllegalStateException("SINK_IDENTITY_MISMATCH");
                Checkpoint checkpoint=new Checkpoint();checkpoint.epoch=rs.getLong(3);checkpoint.sequence=rs.getLong(4);checkpoint.transactionId=rs.getString(5);checkpoint.transactionHash=rs.getString(6);
                if(skipAware){checkpoint.skipOperation=rs.getString(7);checkpoint.skipHash=rs.getString(8);if((checkpoint.skipOperation==null)!=(checkpoint.skipHash==null)||checkpoint.skipOperation!=null&&(!checkpoint.skipOperation.matches("[A-Za-z0-9_-]{8,128}")||!io.github.rivomesh.recovery.FailureEvidence.hash(checkpoint.skipHash)))throw new IllegalStateException("SINK_SKIP_CHECKPOINT_INVALID");}
                if(epoch!=null&&checkpoint.epoch!=epoch)throw new IllegalStateException("SINK_FENCED");return checkpoint;
            }
        }
    }
    @Override public String id(){return settings.id;}
    @Override public boolean includes(TableSchema table){return routing.includes(table);}
    @Override public Consistency consistency(){return Consistency.TRANSACTIONAL;}
    @Override public Checkpoint activate(long epoch)throws Exception{
        if(epoch<1)throw new IllegalArgumentException("SINK_EPOCH_INVALID");
        try(Connection c=connect()){
            return inTransaction(c,()->{
                Checkpoint cp=locked(c,null);
                if(epoch<cp.epoch)throw new IllegalStateException("SINK_FENCED");
                if(cp.epoch!=epoch)sql(c,"UPDATE "+metadata("job")+" SET epoch=? WHERE pipeline_id=? AND subscription_id=?",epoch,settings.pipelineId,settings.id);
                cp.epoch=epoch;
                return cp;
            });
        }
    }
    @Override public Checkpoint checkpoint()throws Exception{try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,30000)){c.setAutoCommit(false);Checkpoint cp=locked(c,null);guard.verify();c.rollback();return cp;}}

    public static Checkpoint readPostgresCheckpoint(Settings settings) throws Exception {
        if (settings.product != TargetProduct.POSTGRESQL) throw new IllegalArgumentException("SINK_PRODUCT_MISMATCH");
        try (var sink = new JdbcSink(settings, OpenMode.DETACHED);
             var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password,
                     Map.of("connectTimeout", "4", "socketTimeout", "5"));
             var guard = new RepairConnectionGuard(connection, 5000)) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            sink.requireCurrentLayout(connection);
            sink.skipAware = sink.skipColumns(connection, false) == 2;
            Checkpoint checkpoint = sink.readCheckpoint(connection, null, false);
            guard.verify();
            connection.rollback();
            return checkpoint;
        }
    }

    record ExchangeCheckpoint(long sequence, long epoch, String observedAt) {}

    static ExchangeCheckpoint exchangeCheckpoint(Settings settings, TableSchema table) throws Exception {
        if (settings.product != TargetProduct.POSTGRESQL) throw new IllegalArgumentException("EXCHANGE_POSTGRESQL_REQUIRED");
        try (var sink = new JdbcSink(settings, OpenMode.DETACHED);
             var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password,
                     Map.of("connectTimeout", "4", "socketTimeout", "5"));
             var guard = new RepairConnectionGuard(connection, 5000)) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            sink.requireCurrentLayout(connection);
            sink.skipAware = sink.skipColumns(connection, false) == 2;
            Checkpoint checkpoint = sink.readCheckpoint(connection, null, false);
            if (checkpoint.skipOperation != null || !"COMPLETE".equals(sink.snapshotCheckpoint(connection, table, false).state)) return null;
            if (checkpoint.sequence > 0 && (checkpoint.transactionId == null
                    || !io.github.rivomesh.recovery.FailureEvidence.hash(checkpoint.transactionHash))) return null;
            try (var statement = connection.createStatement(); var row = statement.executeQuery("SELECT clock_timestamp()")) {
                if (!row.next()) return null;
                String observed = row.getTimestamp(1).toInstant().toString();
                guard.verify();
                return new ExchangeCheckpoint(checkpoint.sequence, checkpoint.epoch, observed);
            } finally {
                connection.rollback();
            }
        }
    }

    Checkpoint verifyWriterCut(long maximumEpoch,long sequence,List<TableSchema> tables,
                               Map<String,Journal.SnapshotState> expected)throws Exception{
        try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);boundRecoveryLocks(c);Checkpoint checkpoint=locked(c,null);
            requireWriterCut(c,checkpoint,maximumEpoch,sequence,tables,expected);
            guard.verify();c.rollback();return checkpoint;
        }
    }

    void requireRouteCut(Connection connection,TableSchema table,Journal.SnapshotState snapshot,
                         long sequence,long maximumEpoch)throws Exception{
        Checkpoint receipt=locked(connection,null);
        if(receipt.skipOperation!=null)throw new IllegalStateException("ROUTE_CUTOVER_GAP_REQUIRES_PLAN");
        requireWriterCut(connection,receipt,maximumEpoch,sequence,
                table==null?List.of():List.of(table),table==null?Map.of():Map.of(table.id,snapshot));
    }

    void requireTargetAdditionCut(Connection connection,List<TableSchema> tables,Map<String,Journal.SnapshotState> snapshots,
                                  long sequence,long maximumEpoch,boolean lock)throws Exception{
        Checkpoint receipt=readCheckpoint(connection,null,lock);
        if(receipt.skipOperation!=null)throw new IllegalStateException("TARGET_ADDITION_GAP_REQUIRES_PLAN");
        requireWriterCut(connection,receipt,maximumEpoch,sequence,tables,snapshots,lock);
    }

    private void requireWriterCut(Connection c,Checkpoint checkpoint,long maximumEpoch,long sequence,
                                  List<TableSchema> tables,Map<String,Journal.SnapshotState> expected)throws Exception{
        requireWriterCut(c,checkpoint,maximumEpoch,sequence,tables,expected,true);
    }
    private void requireWriterCut(Connection c,Checkpoint checkpoint,long maximumEpoch,long sequence,
                                  List<TableSchema> tables,Map<String,Journal.SnapshotState> expected,boolean lock)throws Exception{
        boolean validReceipt=sequence==0?checkpoint.transactionId==null&&checkpoint.transactionHash==null:
                checkpoint.transactionId!=null&&io.github.rivomesh.recovery.FailureEvidence.hash(checkpoint.transactionHash);
        if(checkpoint.epoch<1||checkpoint.epoch>maximumEpoch||sequence!=checkpoint.sequence||!validReceipt)
            throw new IllegalStateException("WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED");
        for(TableSchema table:tables){
            SnapshotCheckpoint actual=snapshotCheckpoint(c,table,lock);
            Journal.SnapshotState original=expected.get(table.id);
            if(!"COMPLETE".equals(actual.state)||!original.snapshotId.equals(actual.snapshotId)
                    ||original.nextPart!=actual.nextPart||original.rows!=actual.rows)
                throw new IllegalStateException("WRITER_ASSIGNMENT_TARGET_SNAPSHOT_CHANGED");
            validateShape(c,table);
        }
    }

    /** The exact business checkpoint and snapshot must still be visible under the target writer lock. */
    Checkpoint fenceWriterCut(long parkedEpoch,Checkpoint prior,List<TableSchema> tables,
                              Map<String,Journal.SnapshotState> snapshots,JournalWriterAssignment.FenceAuthorization authorize)throws Exception{
        if(prior.epoch<1||parkedEpoch<=prior.epoch||parkedEpoch-prior.epoch!=1)
            throw new IllegalArgumentException("HANDOFF_TARGET_EPOCH_INVALID");
        try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,5000)){
            c.setAutoCommit(false);boundRecoveryLocks(c);
            Checkpoint actual=locked(c,null);
            requireWriterCut(c,actual,parkedEpoch,prior.sequence,tables,snapshots);
            long observed=actual.epoch;
            if(observed!=prior.epoch&&observed!=parkedEpoch)throw new IllegalStateException("HANDOFF_TARGET_CUT_CHANGED");
            actual.epoch=prior.epoch;
            if(!Codec.encode(actual).equals(Codec.encode(prior)))throw new IllegalStateException("HANDOFF_TARGET_CUT_CHANGED");
            guard.verify();authorize.verify();
            if(observed!=parkedEpoch&&sql(c,"UPDATE "+metadata("job")+" SET epoch=? WHERE pipeline_id=? AND subscription_id=? AND epoch=?",
                    parkedEpoch,settings.pipelineId,settings.id,observed)!=1)
                throw new IllegalStateException("HANDOFF_TARGET_CUT_CHANGED");
            guard.verify();c.commit();actual.epoch=parkedEpoch;return actual;
        }
    }

    interface CheckpointAction<T>{T run(Checkpoint checkpoint)throws Exception;}
    /** Recovery caller must already hold a PAUSED pipeline's journal job/subscription locks. */
    <T>T withRecoveryCheckpoint(long epoch,Checkpoint expected,CheckpointAction<T> action)throws Exception{
        try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);validateMetadata(c);Checkpoint actual=locked(c,epoch);
            if(!Codec.encode(actual).equals(Codec.encode(expected)))throw new IllegalStateException("FAILURE_CHECKPOINT_CHANGED");
            guard.verify();T result=action.run(actual);c.rollback();return result;
        }
    }
    private void skipScope(io.github.rivomesh.recovery.SkipPlan plan){
        plan.validate();if(!settings.pipelineId.equals(plan.pipelineId)||!settings.id.equals(plan.subscriptionId)||!settings.generation.equals(plan.generation)||!settings.fingerprint.equals(plan.fingerprint))throw new IllegalStateException("SKIP_TARGET_SCOPE_CHANGED");
        if(settings.product!=TargetProduct.POSTGRESQL&&settings.product!=TargetProduct.MYSQL&&settings.product!=TargetProduct.H2)throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
    }
    private boolean skipTableExists(Connection c)throws Exception{
        try(Statement s=c.createStatement();ResultSet ignored=s.executeQuery("SELECT operation_id,plan_hash,payload_hash,payload FROM "+metadata("skip")+" WHERE 1=0")){return true;}
        catch(SQLException missing){if("42P01".equals(missing.getSQLState())||"42S02".equals(missing.getSQLState())||missing.getErrorCode()==1146)return false;throw missing;}
    }
    /** Source PREPARED intent and whole-pipeline fence must precede this additive native DDL. */
    void prepareSkipMetadata(io.github.rivomesh.recovery.SkipPlan plan)throws Exception{
        skipScope(plan);
        try(Connection c=connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,30000)){
            validateMetadata(c);Set<String> columns=skipColumnNames(c);boolean receiptExists=skipTableExists(c);
            if(!receiptExists&&!columns.isEmpty())throw new IllegalStateException("SINK_SKIP_METADATA_LOST");
            Checkpoint checkpoint=locked(c,plan.epoch);
            if(checkpoint.sequence!=plan.acknowledged&&checkpoint.sequence!=plan.sequence)throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");
            if(!receiptExists)ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("skip")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,operation_id VARCHAR(128) NOT NULL,stream_seq BIGINT NOT NULL,plan_hash VARCHAR(64) NOT NULL,payload_hash VARCHAR(64) NOT NULL,payload "+(mysql()?"LONGTEXT":settings.product==TargetProduct.H2?"CLOB":"TEXT")+" NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,operation_id),UNIQUE(pipeline_id,subscription_id,stream_seq))"+(mysql()?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin":""));
            // Receipt table first: every legitimate interrupted column migration keeps this table.
            if(!columns.contains("skip_operation"))addSkipColumn(c,"skip_operation",128);
            if(!columns.contains("skip_hash"))addSkipColumn(c,"skip_hash",64);
            skipAware=skipColumns(c,false)==2;deadline.verify();
        }
    }
    private void addSkipColumn(Connection c,String name,int length)throws Exception{
        try{ddl(c,"ALTER TABLE "+metadata("job")+" ADD COLUMN "+q(name)+" VARCHAR("+length+")");}
        catch(SQLException duplicate){if(!"42701".equals(duplicate.getSQLState())&&!"42S21".equals(duplicate.getSQLState())&&duplicate.getErrorCode()!=1060)throw duplicate;if(!skipColumnNames(c).contains(name))throw duplicate;}
    }
    private void skipStorage(Connection c)throws Exception{
        if(!skipAware||!skipTableExists(c))throw new IllegalStateException("SINK_SKIP_METADATA_LOST");validateMetadata(c);
        if(mysql())try(PreparedStatement p=c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")){
            p.setString(1,settings.metadataSchema);p.setString(2,metadataName("skip"));try(ResultSet r=p.executeQuery()){if(!r.next()||!"InnoDB".equalsIgnoreCase(r.getString(1)))throw new IllegalStateException("SINK_SKIP_METADATA_NOT_TRANSACTIONAL");}
        }
    }
    private io.github.rivomesh.recovery.SkipReceipt skipReceipt(Connection c,io.github.rivomesh.recovery.SkipPlan plan)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT plan_hash,payload_hash,payload FROM "+metadata("skip")+" WHERE pipeline_id=? AND subscription_id=? AND operation_id=?")){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);p.setString(3,plan.id);try(ResultSet r=p.executeQuery()){
                if(!r.next())return null;if(!plan.hash().equals(r.getString(1)))throw new IllegalStateException("SKIP_REQUEST_CONFLICT");
                StringBuilder text=new StringBuilder();try(java.io.Reader input=r.getCharacterStream(3)){char[] b=new char[1024];int n;while((n=input.read(b))!=-1){if(text.length()+n>32768)throw new IllegalStateException("SINK_SKIP_RECEIPT_TOO_LARGE");text.append(b,0,n);}}
                String payload=text.toString();if(!Codec.sha256(payload).equals(r.getString(2)))throw new IllegalStateException("SINK_SKIP_RECEIPT_CHANGED");io.github.rivomesh.recovery.SkipReceipt receipt=Codec.decode(payload,io.github.rivomesh.recovery.SkipReceipt.class);receipt.validate(plan);if(receipt.executionRequest==null)throw new IllegalStateException("SINK_SKIP_RECEIPT_INVALID");return receipt;
            }
        }
    }
    private void skipTables(Connection c,io.github.rivomesh.recovery.SkipPlan plan,io.github.rivomesh.recovery.FailureEvidence evidence)throws Exception{
        for(String reference:plan.schemaVersions){TableSchema table=evidence.schemas.get(reference);if(table==null||!includes(table))throw new IllegalStateException("SKIP_HISTORICAL_SCHEMA_CHANGED");
            TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
            if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");validateShape(c,table);RepairDependencies.verify(c,settings.product,destination(table),targetName(table),table(table));
        }
    }
    private void skippedCheckpoint(Checkpoint cp,io.github.rivomesh.recovery.SkipPlan plan,io.github.rivomesh.recovery.SkipReceipt receipt){
        if(cp.epoch!=plan.epoch||cp.sequence!=plan.sequence||!plan.transactionId.equals(cp.transactionId)||!plan.projectedHash.equals(cp.transactionHash)||!plan.id.equals(cp.skipOperation)||!receipt.hash().equals(cp.skipHash))throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");
    }
    <T>T withSkipPreflight(io.github.rivomesh.recovery.SkipPlan plan,io.github.rivomesh.recovery.FailureEvidence evidence,CheckpointAction<T> action)throws Exception{
        skipScope(plan);
        try(Connection c=connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);Checkpoint cp=locked(c,plan.epoch);validateMetadata(c);
            if(!Codec.encode(cp).equals(Codec.encode(plan.expectedCheckpoint)))throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");skipTables(c,plan,evidence);
            deadline.verify();T result=action.run(cp);c.rollback();return result;
        }
    }
    /** Native receipt and safe progress commit in one transaction; no business DML is executed. */
    io.github.rivomesh.recovery.SkipReceipt skip(io.github.rivomesh.recovery.SkipPlan plan,io.github.rivomesh.recovery.FailureEvidence evidence)throws Exception{
        return skip(plan,evidence,io.github.rivomesh.recovery.SkipResolution.create(plan.id,plan.id,"SKIP_COMMITTED",plan.createdBy,plan.reason));
    }
    io.github.rivomesh.recovery.SkipReceipt skip(io.github.rivomesh.recovery.SkipPlan plan,io.github.rivomesh.recovery.FailureEvidence evidence,io.github.rivomesh.recovery.SkipResolution execution)throws Exception{
        skipScope(plan);
        execution.validate();if(!plan.id.equals(execution.planId)||!"SKIP_COMMITTED".equals(execution.action))throw new IllegalArgumentException("SKIP_RESOLUTION_INVALID");
        try(Connection c=connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);Checkpoint cp=locked(c,plan.epoch);skipStorage(c);io.github.rivomesh.recovery.SkipReceipt prior=skipReceipt(c,plan);
            if(prior!=null){skippedCheckpoint(cp,plan,prior);c.rollback();return prior;}
            if(!Codec.encode(cp).equals(Codec.encode(plan.expectedCheckpoint)))throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");skipTables(c,plan,evidence);
            io.github.rivomesh.recovery.SkipReceipt receipt=new io.github.rivomesh.recovery.SkipReceipt();receipt.operationId=plan.id;receipt.planHash=plan.hash();receipt.pipelineId=plan.pipelineId;receipt.subscriptionId=plan.subscriptionId;receipt.generation=plan.generation;receipt.fingerprint=plan.fingerprint;receipt.transactionId=plan.transactionId;receipt.projectedHash=plan.projectedHash;receipt.epoch=plan.epoch;receipt.sequence=plan.sequence;receipt.committedAt=java.time.Instant.now().toString();receipt.executionRequest=execution.requestId;receipt.executedBy=execution.actor;receipt.executionReason=execution.reason;receipt.executionReasonHash=Codec.sha256(execution.reason);receipt.validate(plan);
            sql(c,"INSERT INTO "+metadata("skip")+" (pipeline_id,subscription_id,operation_id,stream_seq,plan_hash,payload_hash,payload) VALUES (?,?,?,?,?,?,?)",plan.pipelineId,plan.subscriptionId,plan.id,plan.sequence,plan.hash(),receipt.hash(),Codec.encode(receipt));
            sql(c,"UPDATE "+metadata("job")+" SET stream_seq=?,transaction_id=?,transaction_hash=?,"+q("skip_operation")+"=?,"+q("skip_hash")+"=? WHERE pipeline_id=? AND subscription_id=?",plan.sequence,plan.transactionId,plan.projectedHash,plan.id,receipt.hash(),settings.pipelineId,settings.id);
            deadline.verify();c.commit();return receipt;
        }
    }
    interface SkipReceiptAction<T>{T run(io.github.rivomesh.recovery.SkipReceipt receipt)throws Exception;}
    /** Read-only snapshot for the admin dialog. No DDL, activation, ACK or normalization. */
    Map<String,Object> skipProof(io.github.rivomesh.recovery.SkipPlan plan)throws Exception{
        skipScope(plan);try(Connection c=connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,30000)){
            int columns=skipColumns(c,true);boolean tableExists=skipTableExists(c);if(!tableExists&&columns>0)throw new IllegalStateException("SINK_SKIP_METADATA_LOST");
            c.setAutoCommit(false);Checkpoint cp=locked(c,plan.epoch);validateMetadata(c);io.github.rivomesh.recovery.SkipReceipt receipt=tableExists?skipReceipt(c,plan):null;
            String state;if(receipt!=null){if(columns!=2)throw new IllegalStateException("SINK_RECOVERY_METADATA_INCOMPLETE");skipStorage(c);skippedCheckpoint(cp,plan,receipt);state="COMMITTED";}
            else{if(!Codec.encode(cp).equals(Codec.encode(plan.expectedCheckpoint)))throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");state="ABSENT";}
            deadline.verify();Map<String,Object> result=new LinkedHashMap<>();result.put("state",state);result.put("metadataReady",columns==2&&tableExists);result.put("checkpoint",cp);result.put("receipt",receipt);c.rollback();return result;
        }
    }
    /** Holds native proof through the caller's journal completion or controlled cancellation. */
    <T>T resolveSkip(io.github.rivomesh.recovery.SkipPlan plan,boolean committed,SkipReceiptAction<T> action)throws Exception{
        skipScope(plan);
        try(Connection c=connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);Checkpoint cp=locked(c,plan.epoch);skipStorage(c);io.github.rivomesh.recovery.SkipReceipt receipt=skipReceipt(c,plan);
            if(committed){if(receipt==null)throw new IllegalStateException("SKIP_NATIVE_COMMIT_NOT_PROVEN");skippedCheckpoint(cp,plan,receipt);}
            else if(receipt!=null)throw new IllegalStateException("SKIP_ALREADY_COMMITTED");else if(!Codec.encode(cp).equals(Codec.encode(plan.expectedCheckpoint)))throw new IllegalStateException("SKIP_NATIVE_CHECKPOINT_CHANGED");
            deadline.verify();T result=action.run(receipt);c.rollback();return result;
        }
    }
    @Override public TargetRead validationRead(TableSchema schema,Checkpoint expected,long maximumMillis,int maximumRowBytes)throws Exception{
        if(expected==null||expected.epoch<1||expected.sequence<0||maximumMillis<1000||maximumMillis>86400000||maximumRowBytes<1024||maximumRowBytes>32*1024*1024)throw new IllegalArgumentException("VALIDATION_TARGET_READ_LIMIT_INVALID");
        TableSchema table=Codec.decode(Codec.encode(schema),TableSchema.class);table.validate();destination(table);
        Checkpoint checkpoint=Codec.decode(Codec.encode(expected),Checkpoint.class);
        return new JdbcTargetRead(connect(),table,settings.product,validationSql(table),maximumRowBytes,maximumMillis,c->{
            Checkpoint actual=locked(c,checkpoint.epoch);
            if(actual.sequence!=checkpoint.sequence||!Objects.equals(actual.transactionId,checkpoint.transactionId)||!Objects.equals(actual.transactionHash,checkpoint.transactionHash))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
            if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");validateShape(c,table);
        });
    }
    String validationSql(TableSchema table){
        List<String> columns=new ArrayList<>();for(TableSchema.Column column:table.columns){String value=q(column.name);
            if(column.type==TableSchema.Type.TIME&&mysql())value="CAST("+value+" AS CHAR)";
            if(column.type==TableSchema.Type.TIME&&!mysql()&&settings.product!=TargetProduct.H2){
                String seconds=dm()?"(EXTRACT(DAY FROM "+value+")*86400+EXTRACT(HOUR FROM "+value+")*3600+EXTRACT(MINUTE FROM "+value+")*60+EXTRACT(SECOND FROM "+value+"))":"EXTRACT(EPOCH FROM "+value+")";
                value="CAST(CAST("+seconds+" AS NUMERIC(20,6))*1000000 AS NUMERIC(20,0))";
            }columns.add(value);
        }
        if(table.keyless())columns.add(q(ROW_ID));
        return "SELECT "+String.join(",",columns)+" FROM "+table(table);
    }
    private boolean compensationStorageExists(Connection c)throws SQLException {
        try (ResultSet tables = c.getMetaData().getTables(mysql() ? settings.metadataSchema : c.getCatalog(),
                mysql() ? null : settings.metadataSchema, metadataName("compensation"), new String[]{"TABLE"})) {
            while (tables.next()) if (metadataName("compensation").equals(tables.getString("TABLE_NAME"))) return true;
            return false;
        }
    }

    private void prepareCompensationStorage()throws Exception {
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, 30000)) {
            if (!compensationStorageExists(c)) {
                ddl(c, "CREATE TABLE IF NOT EXISTS " + metadata("compensation")
                        + " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
                        + "operation_id VARCHAR(128) NOT NULL,request_hash VARCHAR(64) NOT NULL,payload_hash VARCHAR(64) NOT NULL,"
                        + "payload " + (mysql() ? "LONGTEXT" : settings.product == TargetProduct.H2 ? "CLOB" : "TEXT")
                        + " NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,operation_id))"
                        + (mysql() ? " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin" : ""));
            }
            guard.verify();
        }
    }

    private void boundRecoveryLocks(Connection c)throws SQLException {
        // A disconnected JDBC client can leave a backend waiting on a lock.
        // Let the engine release its transaction before the client-side guard expires.
        try(Statement statement=c.createStatement()){
            if(settings.product==TargetProduct.POSTGRESQL){
                statement.execute("SET LOCAL lock_timeout = '20s'");
            }else if(settings.product==TargetProduct.MYSQL){
                statement.execute("SET SESSION innodb_lock_wait_timeout = 20");
                statement.execute("SET SESSION lock_wait_timeout = 20");
            }
        }
    }

    Map<String,Object> compensationReceipt(String operation, String requestHash)throws Exception {
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, 30000)) {
            if (!compensationStorageExists(c)) return null;
            c.setAutoCommit(false);
            boundRecoveryLocks(c);
            locked(c, null);
            Map<String,Object> receipt = compensationReceipt(c, operation, requestHash);
            guard.verify();
            c.rollback();
            return receipt;
        }
    }

    private Map<String,Object> compensationReceipt(Connection c, String operation, String requestHash)throws Exception {
        String query = "SELECT request_hash,payload_hash,payload FROM " + metadata("compensation")
                + " WHERE pipeline_id=? AND subscription_id=? AND operation_id=?";
        try (PreparedStatement read = c.prepareStatement(query)) {
            read.setString(1, settings.pipelineId);
            read.setString(2, settings.id);
            read.setString(3, operation);
            try (ResultSet result = read.executeQuery()) {
                if (!result.next()) return null;
                String payload = JdbcGapVerificationLedger.bounded(result.getCharacterStream(3), 512 * 1024);
                if (!requestHash.equals(result.getString(1))) throw new IllegalStateException("COMPENSATION_REQUEST_CONFLICT");
                if (!Codec.sha256(payload).equals(result.getString(2))) throw new IllegalStateException("COMPENSATION_RECEIPT_CHANGED");
                @SuppressWarnings("unchecked") Map<String,Object> receipt = Codec.decode(payload, Map.class);
                if (result.next() || !operation.equals(receipt.get("operation"))
                        || !settings.generation.equals(receipt.get("generation"))
                        || !settings.fingerprint.equals(receipt.get("fingerprint"))
                        || !Arrays.asList("COMPENSATION_COMPLETED","CORRECTION_COMPLETED").contains(receipt.get("code")))
                    throw new IllegalStateException("COMPENSATION_RECEIPT_CHANGED");
                return receipt;
            }
        }
    }

    private List<Cell> compensationRow(Connection c, CompensationRows.Row row, RepairConnectionGuard guard)throws Exception {
        String predicate = keys(row.table).stream().map(key -> q(key) + "=?").collect(Collectors.joining(" AND "));
        try (PreparedStatement read = c.prepareStatement(validationSql(row.table) + " WHERE " + predicate + " FOR UPDATE")) {
            if (row.table.keyless()) read.setString(1, row.occurrence);
            else {
                int parameter = 1;
                for (String name : keys(row.table)) {
                    int column = row.table.column(name);
                    bind(read, parameter++, row.table.columns.get(column), row.key.get(column));
                }
            }
            try (ResultSet result = read.executeQuery()) {
                if (!result.next()) return null;
                TargetRead.Row actual = JdbcTargetRead.readRow(result, row.table, settings.product, row.edit==null?4*1024*1024:512*1024, guard::verify);
                if (result.next() || !row.identity.equals(RowValues.identity(row.table, actual.values, actual.rowId)))
                    throw new IllegalStateException("COMPENSATION_IDENTITY_AMBIGUOUS");
                return actual.values;
            }
        }
    }

    Map<String,Object> compensation(Collection<CompensationRows.Row> rows,
            io.github.rivomesh.recovery.FailureEvidenceStore.Envelope retained, boolean correction, String approvedHash,
            String operation, String requestHash, String actor, String reason,
            java.util.function.BooleanSupplier cancelled, CheckpointAction<Void> check)throws Exception {
        repairProduct();
        if(cancelled.getAsBoolean())throw new IllegalStateException("RECOVERY_CANCELLED");
        if (approvedHash != null) prepareCompensationStorage();
        Journal.FailureReview review = retained.value.review;
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, 30000,cancelled)) {
            if (mysql()) c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            boundRecoveryLocks(c);
            Checkpoint checkpoint = locked(c, null);
            if (approvedHash != null) {
                Map<String,Object> prior = compensationReceipt(c, operation, requestHash);
                if (prior != null) return prior;
                RepairDependencies.verify(c, settings.product, settings.metadataSchema, metadataName("compensation"), metadata("compensation"));
                if (mysql()) {
                    try (PreparedStatement p = c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
                        p.setString(1, settings.metadataSchema);
                        p.setString(2, metadataName("compensation"));
                        try (ResultSet r = p.executeQuery()) {
                            if (!r.next() || !"InnoDB".equalsIgnoreCase(r.getString(1)))
                                throw new IllegalStateException("COMPENSATION_RECEIPT_ENGINE_INVALID");
                        }
                    }
                }
            }
            if (checkpoint.epoch != review.epoch) throw new IllegalStateException("COMPENSATION_TARGET_FENCE_REQUIRED");
            if (checkpoint.sequence != review.subscription.acknowledged)
                throw new IllegalStateException("COMPENSATION_CHECKPOINT_RECONCILIATION_REQUIRED");
            if (checkpoint.sequence == 0 ? checkpoint.transactionId != null || checkpoint.transactionHash != null || checkpoint.skipOperation != null
                    : checkpoint.transactionId == null || checkpoint.transactionId.isEmpty()
                      || !io.github.rivomesh.recovery.FailureEvidence.hash(checkpoint.transactionHash))
                throw new IllegalStateException("FAILURE_CHECKPOINT_CONTENT_MISMATCH");
            check.run(checkpoint);
            Map<String,Map<String,Object>> tables = new TreeMap<>();
            List<List<String>> images = new ArrayList<>();
            boolean showRows=correction && approvedHash==null;
            List<Map<String,Object>> details=showRows?new ArrayList<>():null;
            long detailBytes=0;
            Map<CompensationRows.Row,List<Cell>> desiredRows=new LinkedHashMap<>();
            List<CompensationRows.Row> delete = new ArrayList<>(), insert = new ArrayList<>();
            for (CompensationRows.Row row : rows) {
                guard.verify();
                TableSchema table = row.table;
                Map<String,Object> summary = tables.get(table.id);
                if (summary == null) {
                    if (!"COMPLETE".equals(snapshotCheckpoint(c, table).state))
                        throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");
                    validateShape(c, table);
                    RepairDependencies.verify(c, settings.product, destination(table), targetName(table), table(table));
                    summary = new LinkedHashMap<>();
                    summary.put("database", table.database);
                    summary.put("table", targetName(table));
                    summary.put("schemaVersion", table.version);
                    summary.put("identities", 0);
                    summary.put("deletes", 0);
                    summary.put("inserts", 0);
                    tables.put(table.id, summary);
                }
                List<Cell> actual = compensationRow(c, row, guard);
                List<Cell> desiredRow=row.desired(actual);
                desiredRows.put(row,desiredRow);
                String current=CompensationRows.hash(table,actual), desired=CompensationRows.hash(table,desiredRow);
                List<String> image=new ArrayList<>(Arrays.asList(table.id,Codec.sha256(row.identity),current,desired));
                if(correction)image.add(row.edit.name());
                images.add(image);
                if(correction){
                    Map<String,Object> detail=new LinkedHashMap<>();
                    detail.put("table",table.qualifiedName());
                    detail.put("action",row.edit.name());
                    detail.put("rowId",row.occurrence);
                    detail.put("before",correctionValues(table,actual));
                    detail.put("after",correctionValues(table,desiredRow));
                    detail.put("changed",!Objects.equals(current,desired));
                    detailBytes+=Codec.encode(detail).getBytes(StandardCharsets.UTF_8).length;
                    if(detailBytes>512*1024)throw new IllegalArgumentException("CORRECTION_PREVIEW_LIMIT");
                    if(showRows)details.add(detail);
                }
                summary.compute("identities", (key, count) -> (int)count + 1);
                if (Objects.equals(current, desired)) continue;
                if (actual != null) {
                    delete.add(row);
                    summary.compute("deletes", (key, count) -> (int)count + 1);
                }
                if (desiredRow != null) {
                    insert.add(row);
                    summary.compute("inserts", (key, count) -> (int)count + 1);
                }
            }
            Map<String,Object> result = new LinkedHashMap<>();
            result.put("evidenceId", retained.value.id);
            result.put("evidenceHash", retained.hash);
            result.put("pipelineId", settings.pipelineId);
            result.put("subscriptionId", settings.id);
            result.put("generation", settings.generation);
            result.put("fingerprint", settings.fingerprint);
            result.put("errorGeneration", review.subscription.errorGeneration);
            result.put("sequence", Long.toString(review.sequence));
            result.put("checkpoint", Codec.decode(Codec.encode(checkpoint), Map.class));
            result.put("tables", tables);
            String hash = Codec.sha256(Codec.encode(Arrays.asList(correction?"CORRECTION_V1":"COMPENSATION_V1", result, images)));
            result.put("hash", hash);
            guard.verify();
            if (approvedHash == null) {
                c.rollback();
                result.put("code", correction?"CORRECTION_PLAN_READY":"COMPENSATION_PLAN_READY");
                if(showRows)result.put("rows",details);
                return result;
            }
            if (!approvedHash.equals(hash)) throw new IllegalStateException(correction?"CORRECTION_PLAN_CHANGED":"COMPENSATION_PLAN_CHANGED");
            for (CompensationRows.Row row : delete) {
                guard.verify();
                Change removal = new Change();
                removal.operation = Change.Operation.DELETE;
                removal.before = row.key;
                removal.rowId = row.occurrence;
                change(c, row.table, removal);
            }
            for (CompensationRows.Row row : insert) {
                guard.verify();
                insert(c, row.table, desiredRows.get(row), row.occurrence);
            }
            for (CompensationRows.Row row : rows) {
                if (!CompensationRows.equal(row.table, desiredRows.get(row), compensationRow(c, row, guard)))
                    throw new IllegalStateException("COMPENSATION_POSTCHECK_FAILED");
            }
            result.put("code", correction?"CORRECTION_COMPLETED":"COMPENSATION_COMPLETED");
            result.put("operation", operation);
            result.put("actor", actor);
            result.put("reason", reason);
            result.put("completedAt", java.time.Instant.now().toString());
            String payload = Codec.encode(result);
            sql(c, "INSERT INTO " + metadata("compensation") + " VALUES (?,?,?,?,?,?)",
                    settings.pipelineId, settings.id, operation, requestHash, Codec.sha256(payload), payload);
            guard.verify();
            c.commit();
            return result;
        }
    }
    private static Map<String,String> correctionValues(TableSchema table,List<Cell> row){
        if(row==null)return null;
        Map<String,String> values=new LinkedHashMap<>();
        for(int i=0;i<row.size();i++)values.put(table.columns.get(i).name,row.get(i).value);
        return values;
    }
    private List<String> keys(TableSchema table){return table.keyless()?Collections.singletonList(ROW_ID):table.primaryKey.isEmpty()?table.identityKey:table.primaryKey;}
    public static void validateOracleMysqlProjection(TableSchema table){
        if(!"ORACLE".equals(table.sourceEngine))return;
        for(TableSchema.Column column:table.columns){
            if(column.type==TableSchema.Type.DECIMAL&&column.scale>30)
                throw new IllegalArgumentException("ORACLE_MYSQL_DECIMAL_SCALE_UNSUPPORTED");
        }
    }
    private boolean oracleMysqlDialect(TableSchema table){
        return mysql()&&"ORACLE".equals(table.sourceEngine);
    }
    private String type(TableSchema.Column col){
        return TargetConversion.column(settings.product,col,settings.jdbcPolicy).requireType();
    }
    static String columnType(TargetProduct product,TableSchema.Column col){
        if(product==TargetProduct.IBM_DB2)return Db2Profile.type(col);
        if(product==TargetProduct.DM)return DmStorage.type(col);
        if(product==TargetProduct.GBASE_8S)return Gbase8sProfile.type(col);
        if(product==TargetProduct.ORACLE)return OracleSinkProfile.type(col);
        if(product==TargetProduct.SQLSERVER)return SqlServerSinkProfile.type(col);
        boolean mysql=product.mysqlDialect();
        switch(col.type){
            case BOOLEAN:return "BOOLEAN";
            case INT64:return "BIGINT";
            case UINT64:return "DECIMAL(20,0)";
            case DECIMAL:if(col.precision<1||col.precision>1000||col.scale<0||col.scale>col.precision)throw new IllegalArgumentException("DECIMAL_RANGE_INVALID");return "DECIMAL("+col.precision+","+col.scale+")";
            case FLOAT32:return mysql?"FLOAT":"REAL";
            case FLOAT64:return mysql?"DOUBLE":"DOUBLE PRECISION";
            case BYTES:case GEOMETRY:
                if(mysql&&"RAW".equals(col.sourceType))
                    return "VARBINARY("+col.length+")";
                return mysql?"LONGBLOB":product==TargetProduct.H2?"BLOB":"BYTEA";
            case STRING:
                if(GaussDbTextArray.nativeTarget(product,col))return "TEXT[]";
                if(product==TargetProduct.POSTGRESQL){
                    String gaussType=GaussDbCharacterType.postgresType(col);
                    if(gaussType!=null)return gaussType;
                }
                if(col.length>0&&col.length<=4000)return "VARCHAR("+(product.gaussFamily()?Math.multiplyExact(col.length,4):col.length)+")";return mysql?"LONGTEXT":"TEXT";
            case DATE:return "DATE";
            case DATETIME:case TIMESTAMP:return mysql?"DATETIME(6)":"TIMESTAMP(6)";
            case TIME:return mysql||nativePostgresClock(product,col)?"TIME(6)":product==TargetProduct.H2?"VARCHAR(32)":"INTERVAL";
            case JSON:return mysql?"JSON":product==TargetProduct.H2?"CLOB":"JSONB";
            default:throw new IllegalArgumentException("TARGET_TYPE_UNSUPPORTED");
        }
    }
    private String columnDefinitions(TableSchema table){
        var destination=route(table);
        if(TargetOwnership.reserved(destination.table()))throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        var plan=TargetConversion.plan(settings.id,settings.product,settings.uniquePolicy,routing,table,destination,settings.jdbcPolicy);
        List<String> definitions=new ArrayList<>();
        for(int i=0;i<plan.columns().size();i++){
            var column=plan.columns().get(i);
            if(column.destination().equalsIgnoreCase(ROW_ID))throw new IllegalArgumentException("RESERVED_IDENTITY_COLUMN");
            String collation=settings.product.gaussFamily()&&OpenGaussOracleProfile.textKey(table,table.columns.get(i))
                    ?" COLLATE pg_catalog.\"C\"":"";
            definitions.add(q(column.destination())+" "+column.requireType()+collation+(column.nullable()?"":" NOT NULL"));
        }
        if(table.keyless())definitions.add(q(ROW_ID)+" VARCHAR(64) NOT NULL");
        definitions.add("PRIMARY KEY ("+keys(table).stream().map(this::q).collect(Collectors.joining(","))+")");return String.join(",",definitions);
    }
    private boolean registered(Connection c,TableSchema table)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT schema_version,schema_hash FROM "+metadata("table")+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);p.setString(3,table.id);try(ResultSet rs=p.executeQuery()){
                if(!rs.next())return false;if(rs.getInt(1)!=table.version||!rs.getString(2).equals(Codec.sha256(Codec.encode(table))))throw new IllegalStateException("SINK_SCHEMA_MIGRATION_REQUIRED");return true;
            }
        }
    }
    private boolean exists(Connection c,TableSchema table)throws Exception{
        if(routing.shards(table)!=null)return PostgresHashShards.exists(c,route(table));
        if(db2())return Db2Profile.tableExists(c,destination(table),targetName(table));
        if(gbase8s())return Gbase8sProfile.tableExists(c,targetName(table));
        if(oracle())return OracleSinkProfile.tableExists(c,destination(table),targetName(table));
        if(sqlServer())return SqlServerSinkProfile.tableExists(c,destination(table),targetName(table));
        if(settings.product==TargetProduct.OCEANBASE)
            return OceanBaseProfile.tableExists(c,destination(table),targetName(table));
        DatabaseMetaData m=c.getMetaData();try(ResultSet rs=m.getTables(mysql()?destination(table):c.getCatalog(),mysql()?null:destination(table),targetName(table),new String[]{"TABLE"})){while(rs.next())if(targetName(table).equals(rs.getString("TABLE_NAME")))return true;return false;}
    }
    void validateShape(Connection c,TableSchema table)throws Exception{
        validateShape(c,table,null);
    }
    void validateShape(Connection c,TableSchema table,String verifiedWriterTrigger)throws Exception{
        validateShape(c,table,verifiedWriterTrigger,false);
    }
    private void validateShape(Connection c,TableSchema table,String verifiedWriterTrigger,boolean foreignKeyProfile)throws Exception{
        if(verifiedWriterTrigger!=null&&settings.product!=TargetProduct.POSTGRESQL)throw new IllegalArgumentException("TARGET_WRITER_PROFILE_UNSUPPORTED");
        // A zero-row select validates exact quoted names and order without loading data.
        try(Statement st=c.createStatement();ResultSet rs=st.executeQuery("SELECT * FROM "+table(table)+" WHERE 1=0")){
            ResultSetMetaData m=rs.getMetaData();if(m.getColumnCount()!=table.columns.size()+(table.keyless()?1:0))throw new IllegalStateException("TARGET_COLUMN_COUNT_MISMATCH");
            for(int i=0;i<table.columns.size();i++){
                TableSchema.Column col=table.columns.get(i);if(!col.name.equals(m.getColumnName(i+1)))throw new IllegalStateException("TARGET_COLUMN_ORDER_MISMATCH");
                if(col.nullable&&m.isNullable(i+1)==ResultSetMetaData.columnNoNulls)throw new IllegalStateException("TARGET_NULLABILITY_MISMATCH");
                int jdbc=m.getColumnType(i+1);String actual=m.getColumnTypeName(i+1).toLowerCase(Locale.ROOT);boolean matches;
                switch(col.type){
                    case BOOLEAN:matches=jdbc==Types.BOOLEAN||jdbc==Types.BIT||mysql()&&jdbc==Types.TINYINT;break;
                    case INT64:matches=jdbc==Types.BIGINT;break;
                    case UINT64:case DECIMAL:matches=dm()&&DmStorage.textDecimal(col)?jdbc==Types.VARCHAR&&m.getPrecision(i+1)>=col.precision+3:(jdbc==Types.DECIMAL||jdbc==Types.NUMERIC)&&m.getPrecision(i+1)>=(col.type==TableSchema.Type.UINT64?20:col.precision)&&m.getScale(i+1)==(col.type==TableSchema.Type.UINT64?0:col.scale);break;
                    case FLOAT32:matches=jdbc==Types.REAL||jdbc==Types.FLOAT;break;
                    case FLOAT64:matches=jdbc==Types.DOUBLE;break;
                    case STRING:
                        matches=GaussDbTextArray.nativeTarget(settings.product,col)
                                ?jdbc==Types.ARRAY&&Set.of("_text","text[]","pg_catalog._text","\"pg_catalog\".\"_text\"").contains(actual)
                                :Arrays.asList(Types.VARCHAR,Types.LONGVARCHAR,Types.CLOB,Types.CHAR).contains(jdbc)
                                    &&(col.length<1?actual.contains("text")||jdbc==Types.CLOB||jdbc==Types.LONGVARCHAR
                                        :m.getPrecision(i+1)>=col.length||actual.contains("text"));
                        break;
                    case BYTES:case GEOMETRY:matches=Arrays.asList(Types.BINARY,Types.VARBINARY,Types.LONGVARBINARY,Types.BLOB).contains(jdbc);break;
                    case JSON:
                        // openGauss B mode reports the built-in JSONB with its quoted catalog name.
                        matches=actual.equals(mysql()?"json":"jsonb")
                                ||settings.product.gaussFamily()&&jdbc==Types.OTHER&&actual.equals("\"pg_catalog\".\"jsonb\"")
                                ||(settings.product==TargetProduct.H2||dm()||db2())&&jdbc==Types.CLOB;
                        break;
                    case DATE:matches=jdbc==Types.DATE||(settings.product.gaussFamily()||dm())&&jdbc==Types.TIMESTAMP;break;
                    case DATETIME:case TIMESTAMP:
                        matches=jdbc==Types.TIMESTAMP&&temporalPrecision(c,table,col,m.getScale(i+1))>=6
                                &&(!OracleDate.isColumn(col)||actual.equals(mysql()?"datetime":"timestamp"));
                        break;
                    case TIME:
                        if(nativePostgresClock(col)||mysql()&&PostgresClock.isColumn(col))
                            matches=jdbc==Types.TIME&&actual.equals("time")&&temporalPrecision(c,table,col,m.getScale(i+1))==6;
                        else matches=mysql()?jdbc==Types.TIME:(settings.product==TargetProduct.H2||db2())?jdbc==Types.VARCHAR:
                                dm()?actual.equals("interval day to second")&&m.getPrecision(i+1)>=2&&m.getScale(i+1)>=6:actual.equals("interval");
                        break;
                    default:matches=false;
                }
                if(gbase8s()&&col.type==TableSchema.Type.STRING)
                    matches=jdbc==Types.VARCHAR&&m.getPrecision(i+1)>=4*col.length;
                if(dm()&&col.type==TableSchema.Type.STRING)matches=jdbc==Types.CLOB||jdbc==Types.VARCHAR&&col.length>0&&DmProfile.characterCapacity(c,destination(table),targetName(table),col.name)>=col.length;
                if(dm()&&(col.type==TableSchema.Type.BYTES||col.type==TableSchema.Type.GEOMETRY)&&jdbc!=Types.BLOB)matches=matches&&col.length>0&&m.getPrecision(i+1)>=col.length;
                if(oracleMysqlDialect(table)&&"RAW".equals(col.sourceType))
                    matches=jdbc==Types.VARBINARY&&m.getPrecision(i+1)>=col.length;
                if(oracle())matches=OracleSinkProfile.matches(col,m,i+1);
                if(sqlServer())matches=SqlServerSinkProfile.matches(col,m,i+1);
                if(!matches)throw new IllegalStateException("TARGET_COLUMN_TYPE_MISMATCH",new IllegalStateException("column="+col.name+", expected="+col.type+", actual="+actual+", jdbc="+jdbc+", precision="+m.getPrecision(i+1)+", scale="+m.getScale(i+1)));
                if(m.isAutoIncrement(i+1))throw new IllegalStateException("TARGET_IDENTITY_COLUMN_REQUIRES_PLAN");
            }
            if(table.keyless()&&(!ROW_ID.equals(m.getColumnName(m.getColumnCount()))||m.getColumnType(m.getColumnCount())!=Types.VARCHAR||m.getPrecision(m.getColumnCount())<64))throw new IllegalStateException("TARGET_ROW_ID_MISMATCH");
        }
        if(gbase8s()){
            if(!Gbase8sProfile.catalog(c,targetName(table)).primary().equals(keys(table)))
                throw new IllegalStateException("TARGET_PRIMARY_KEY_MISMATCH");
            return;
        }
        Map<Short,String> primary=new TreeMap<>();try(ResultSet rs=c.getMetaData().getPrimaryKeys(mysql()?destination(table):c.getCatalog(),mysql()?null:destination(table),targetName(table))){while(rs.next())primary.put(rs.getShort("KEY_SEQ"),rs.getString("COLUMN_NAME"));}
        if(!new ArrayList<>(primary.values()).equals(keys(table)))throw new IllegalStateException("TARGET_PRIMARY_KEY_MISMATCH");
        if(oracle()){OracleSinkProfile.checkDependencies(c,destination(table),targetName(table));return;}
        if(sqlServer()){SqlServerSinkProfile.checkDependencies(c,destination(table),targetName(table));return;}
        if(oracleMysqlDialect(table))validateOracleMysqlTextKeys(c,table);
        if(settings.product.gaussFamily()&&"ORACLE".equals(table.sourceEngine))
            OpenGaussOracleProfile.requireTextKeyCollation(c,destination(table),table);
        if(settings.product.gaussFamily()){
            // The bundled driver's metadata query uses a function alias rejected by Dolphin mode.
            String query="SELECT 1 FROM pg_catalog.pg_constraint f "
                    +"JOIN pg_catalog.pg_class t ON t.oid=f.conrelid "
                    +"JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace "
                    +"WHERE f.contype='f' AND n.nspname=? AND t.relname=? LIMIT 1";
            try(PreparedStatement statement=c.prepareStatement(query)){
                statement.setString(1,destination(table));
                statement.setString(2,targetName(table));
                try(ResultSet rows=statement.executeQuery()){
                    if(rows.next())throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
                }
            }
        }else if(!foreignKeyProfile)try(ResultSet keys=c.getMetaData().getImportedKeys(
                mysql()?destination(table):c.getCatalog(),mysql()?null:destination(table),targetName(table))){
            if(keys.next())throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
        }
        if(db2()){Db2Profile.requireNoTriggers(c,destination(table),targetName(table));return;}
        if(settings.product!=TargetProduct.H2)try(PreparedStatement p=c.prepareStatement(dm()?"SELECT 1 FROM ALL_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?":"SELECT 1 FROM information_schema.triggers WHERE event_object_schema=? AND event_object_table=?"+(verifiedWriterTrigger==null?"":" AND trigger_name<>?")+" LIMIT 1")){
            p.setString(1,destination(table));p.setString(2,targetName(table));if(verifiedWriterTrigger!=null)p.setString(3,verifiedWriterTrigger);
            try(ResultSet rs=p.executeQuery()){if(rs.next())throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");}
        }
        if(mysql())try(PreparedStatement p=c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")){
            p.setString(1,destination(table));p.setString(2,targetName(table));try(ResultSet rs=p.executeQuery()){if(!rs.next()||!"InnoDB".equalsIgnoreCase(rs.getString(1)))throw new IllegalStateException("TARGET_ENGINE_NOT_TRANSACTIONAL");}
        }
    }
    private void validateOracleMysqlTextKeys(Connection c,TableSchema table)throws SQLException{
        String query="SELECT DATA_TYPE,COLLATION_NAME FROM information_schema.COLUMNS "
                +"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?";
        try(PreparedStatement column=c.prepareStatement(query)){
            column.setString(1,destination(table));
            column.setString(2,targetName(table));
            for(String key:table.primaryKey){
                TableSchema.Column definition=table.columns.get(table.column(key));
                if(definition.type!=TableSchema.Type.STRING)continue;
                column.setString(3,key);
                try(ResultSet rows=column.executeQuery()){
                    if(!rows.next()||!"varchar".equalsIgnoreCase(rows.getString(1))
                            ||!"utf8mb4_0900_bin".equalsIgnoreCase(rows.getString(2)))
                        throw new IllegalStateException("ORACLE_MYSQL_TEXT_KEY_COLLATION_REQUIRES_PLAN");
                }
            }
        }
    }
    private boolean nativePostgresClock(TableSchema.Column column){
        return nativePostgresClock(settings.product,column);
    }
    private static boolean nativePostgresClock(TargetProduct product,TableSchema.Column column){
        return product==TargetProduct.POSTGRESQL&&PostgresClock.isColumn(column);
    }
    private int temporalPrecision(Connection c,TableSchema table,TableSchema.Column column,int reported)throws SQLException{
        if(!mysql())return reported;
        // Connector/J reports numeric scale rather than DATETIME fractional precision in result metadata.
        try(PreparedStatement p=c.prepareStatement("SELECT DATETIME_PRECISION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?")){
            p.setString(1,destination(table));p.setString(2,targetName(table));p.setString(3,column.name);try(ResultSet rs=p.executeQuery()){return rs.next()?rs.getInt(1):-1;}
        }
    }
    @Override public synchronized void prepare(long epoch,TableSchema table)throws Exception{
        table.validate();
        boolean reuse = settings.reuseBusinessStructure;
        if (reuse && (settings.product != TargetProduct.POSTGRESQL && settings.product != TargetProduct.MYSQL
                || routing.shards(table) != null))
            throw new IllegalStateException("TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED");
        if(dm())DmStorage.plan(table,settings.acknowledgeTextConversions);
        if(oracleMysqlDialect(table))validateOracleMysqlProjection(table);
        if(gbase8s())Gbase8sProfile.validate(table,settings.uniquePolicy);
        if(settings.product.mppPostgres() && settings.uniquePolicy != UniquePolicy.DOWNGRADE_BUSINESS)
            throw new IllegalArgumentException("MPP_TARGET_UNIQUE_POLICY_UNSUPPORTED");
        String definition=reuse?null:columnDefinitions(table);
        List<IndexPolicy.Decision> indexes=reuse?List.of():IndexPolicy.plan(table,settings.product,settings.uniquePolicy);
        for(IndexPolicy.Decision index:indexes)if("REQUIRES_PLAN".equals(index.action))throw new IllegalStateException("INDEX_CONVERSION_REQUIRES_PLAN");
        if(oracle())OracleSinkProfile.validate(table,keys(table),indexes);
        if(sqlServer())SqlServerSinkProfile.validate(table,targetName(table),keys(table),indexes);
        try(Connection c=connect()){
            if(settings.product==TargetProduct.OCEANBASE&&oracleMysqlDialect(table))OceanBaseProfile.requireOracleCollation(c);
            if(settings.product.gaussFamily()&&"ORACLE".equals(table.sourceEngine))OpenGaussOracleProfile.check(c);
            inTransaction(c,()->{
                locked(c,epoch);
                boolean known=registered(c,table);
                if(reuse){
                    if(!exists(c,table))throw new IllegalStateException(known?"TARGET_TABLE_MISSING_REBUILD_REQUIRED":"TARGET_EXISTING_STRUCTURE_REQUIRED");
                    validateShape(c,table,null,settings.postgresExistingForeignKeys);
                }else createNamespace(c,destination(table));
                requireCurrentOwnership(c,destination(table));
                TargetOwnership.initialize(c,destination(table),settings.product==TargetProduct.OCEANBASE,ownershipTable());
                locked(c,epoch);
                TargetOwnership.claim(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                boolean existing=exists(c,table);
                if(known&&!existing)throw new IllegalStateException("TARGET_TABLE_MISSING_REBUILD_REQUIRED");
                if(reuse&&!existing)throw new IllegalStateException("TARGET_EXISTING_STRUCTURE_REQUIRED");
                var layout=routing.shards(table);
                if(layout!=null){
                    var shards=new PostgresHashShards(settings);
                    if(known){
                        shards.verify(c,table.id,route(table),layout);
                        for(var leaf:layout.partitions())
                            TargetOwnership.verify(c,leaf.namespace(),leaf.table(),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                    }else{
                        if(existing)throw new IllegalStateException("HASH_SHARD_TARGET_ALREADY_EXISTS");
                        for(String schema:layout.partitions().stream().map(TableRouting.Destination::namespace).distinct().toList()){
                            if(schema.equals(destination(table)))continue;
                            createNamespace(c,schema);
                            requireCurrentOwnership(c,schema);
                            TargetOwnership.initialize(c,schema,false,ownershipTable());
                        }
                        shards.create(c,route(table),layout,definition);
                        for(var leaf:layout.partitions())
                            TargetOwnership.claim(c,leaf.namespace(),leaf.table(),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                        shards.register(c,table.id,route(table),layout);
                    }
                }else if(!existing){
                    createNamespace(c,destination(table));
                    String storage=mysql()?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE="
                            +(oracleMysqlDialect(table)?"utf8mb4_0900_bin":"utf8mb4_bin"):"";
                    ddl(c,"CREATE TABLE IF NOT EXISTS "+table(table)+" ("+definition+")"+storage);
                }
                // MySQL/DM DDL can commit; reacquire the local fence before registering any result.
                locked(c,epoch);validateShape(c,table,null,settings.postgresExistingForeignKeys);
                if(settings.postgresExistingForeignKeys)verifyPostgresOwnedForeignKeys(c,table);
                TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                if(!known){
                    try(Statement st=c.createStatement();ResultSet rs=st.executeQuery(probeAnyRow(table))){if(rs.next())throw new IllegalStateException("EXISTING_TARGET_REQUIRES_PLAN");}
                }
                if(!reuse)createIndexes(c,table,indexes);
                locked(c,epoch);known=registered(c,table);
                if(!known){
                    sql(c,"INSERT INTO "+metadata("table")+" (pipeline_id,subscription_id,table_id,schema_version,schema_hash,next_part,row_count) VALUES (?,?,?,?,?,0,0)",settings.pipelineId,settings.id,table.id,table.version,Codec.sha256(Codec.encode(table)));
                }
                return null;
            });
            schemas.put(table.id,Codec.decode(Codec.encode(table),TableSchema.class));
        }
    }
    private String probeAnyRow(TableSchema table){
        if(sqlServer())return "SELECT TOP (1) 1 FROM "+table(table);
        return gbase8s()?"SELECT FIRST 1 1 FROM "+table(table):"SELECT 1 FROM "+table(table)+(oracle()||db2()?" FETCH FIRST 1 ROWS ONLY":" LIMIT 1");
    }
    private void createIndexes(Connection c,TableSchema table,List<IndexPolicy.Decision> indexes)throws Exception{
        Map<String,List<String>> columns=new HashMap<>();Map<String,Boolean> unique=new HashMap<>();
        Set<String> nonPlainIndexes=new HashSet<>();
        if(settings.product.gaussFamily()){
            GaussIndexCatalog.read(c,destination(table),targetName(table)).forEach((name,index)->{
                columns.put(name,index.columns());
                unique.put(name,index.unique());
                if(!index.plain())nonPlainIndexes.add(name);
            });
        }else if(gbase8s()){
            Gbase8sProfile.catalog(c,targetName(table)).indexes().forEach((name,index)->{
                columns.put(name,index.columns());
                unique.put(name,index.unique());
                if(!index.ascending())nonPlainIndexes.add(name);
            });
        }else if(sqlServer()){
            readSqlServerIndexes(c,table,columns,unique,nonPlainIndexes);
        }else try(ResultSet rs=c.getMetaData().getIndexInfo(mysql()?destination(table):c.getCatalog(),mysql()?null:destination(table),targetName(table),false,false)){
            while(rs.next()){String name=rs.getString("INDEX_NAME"),column=rs.getString("COLUMN_NAME");if(name==null||column==null)continue;columns.computeIfAbsent(name,k->new ArrayList<>()).add(column);unique.put(name,!rs.getBoolean("NON_UNIQUE"));}
        }
        for(IndexPolicy.Decision index:indexes){
            if(columns.containsKey(index.targetName)){
                if(nonPlainIndexes.contains(index.targetName)
                        ||!columns.get(index.targetName).equals(index.columns)||unique.get(index.targetName)!=index.unique)
                    throw new IllegalStateException("TARGET_INDEX_DEFINITION_MISMATCH");
            }else ddl(c,"CREATE "+(index.unique?"UNIQUE ":"")+"INDEX "+(dm()||gbase8s()||oracle()||db2()?q(destination(table))+".":"")+q(index.targetName)+" ON "+table(table)+" ("+index.columns.stream().map(this::q).collect(Collectors.joining(","))+")");
        }
        // Existing unique constraints cannot be silently dropped. Produce a separate migration plan.
        if(settings.uniquePolicy==UniquePolicy.DOWNGRADE_BUSINESS)for(String name:columns.keySet())if(unique.get(name)&&!columns.get(name).equals(keys(table))&&!columns.get(name).equals(table.identityKey)){
            String restored=settings.product==TargetProduct.POSTGRESQL
                    ?PostgresAdoptedUnique.runtimeConstraint(c,settings,destination(table),table):null;
            if(!name.equals(restored))throw new IllegalStateException("EXISTING_UNIQUE_REQUIRES_PLAN");
        }
    }
    private void readSqlServerIndexes(Connection c, TableSchema table, Map<String,List<String>> columns,
                                      Map<String,Boolean> unique, Set<String> nonPlainIndexes) throws SQLException {
        // JDBC getIndexInfo queries partition statistics, which requires database-wide performance privileges.
        try (PreparedStatement query = c.prepareStatement("""
                SELECT i.name, i.is_unique, c.name, ic.key_ordinal,
                       CASE WHEN i.type IN (1,2) AND i.has_filter=0 AND i.is_disabled=0
                                 AND i.is_hypothetical=0 AND ic.key_ordinal>0 AND ic.is_descending_key=0
                            THEN 1 ELSE 0 END
                FROM sys.indexes i
                JOIN sys.tables t ON t.object_id=i.object_id
                JOIN sys.schemas s ON s.schema_id=t.schema_id
                LEFT JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
                LEFT JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
                WHERE s.name=? AND t.name=? AND i.name IS NOT NULL
                ORDER BY i.name, ic.key_ordinal
                """)) {
            query.setString(1, destination(table));
            query.setString(2, targetName(table));
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    unique.put(name, rows.getBoolean(2));
                    List<String> indexColumns = columns.computeIfAbsent(name, ignored -> new ArrayList<>());
                    if (rows.getInt(4) > 0) indexColumns.add(rows.getString(3));
                    if (!rows.getBoolean(5)) nonPlainIndexes.add(name);
                }
            }
        }
    }
    private void bind(PreparedStatement p,int n,TableSchema.Column col,Cell value)throws Exception{
        if(value==null||!value.present)throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");
        if(value.value==null){p.setNull(n,db2()?Db2Profile.jdbcType(col):Types.NULL);return;}
        String v=value.value;
        if(gbase8s()&&col.type==TableSchema.Type.STRING&&v.isEmpty())
            throw new IllegalArgumentException("GBASE8S_EMPTY_STRING_REQUIRES_PLAN");
        if(oracle()){
            if(col.type==TableSchema.Type.STRING&&v.isEmpty())throw new IllegalArgumentException("ORACLE_SINK_EMPTY_STRING_REQUIRES_PLAN");
            if(OracleSinkProfile.textLob(col)){p.setCharacterStream(n,new java.io.StringReader(col.type==TableSchema.Type.JSON?JsonValues.text(v):v));return;}
            if(col.type==TableSchema.Type.BOOLEAN){
                if(!List.of("true","false","1","0").contains(v))throw new IllegalArgumentException("BOOLEAN_VALUE_INVALID");
                p.setInt(n,v.equals("true")||v.equals("1")?1:0);return;
            }
        }
        if(sqlServer()&&(col.type==TableSchema.Type.STRING||col.type==TableSchema.Type.JSON)){
            p.setNString(n,col.type==TableSchema.Type.JSON?JsonValues.text(v):v);return;
        }
        if(GaussDbTextArray.nativeTarget(settings.product,col)){p.setObject(n,v,Types.OTHER);return;}
        if(dm()&&DmStorage.textDecimal(col)){p.setString(n,new BigDecimal(v).setScale(col.scale,java.math.RoundingMode.UNNECESSARY).toPlainString());return;}
        switch(col.type){
            case INT64:p.setLong(n,new BigDecimal(v).longValueExact());break;
            case UINT64:case DECIMAL:p.setBigDecimal(n,new BigDecimal(v));break;
            case FLOAT32:p.setFloat(n,Float.parseFloat(v));break;
            case FLOAT64:p.setDouble(n,Double.parseDouble(v));break;
            case BOOLEAN:if(!Arrays.asList("true","false","1","0").contains(v))throw new IllegalArgumentException("BOOLEAN_VALUE_INVALID");p.setBoolean(n,v.equals("true")||v.equals("1"));break;
            case BYTES:case GEOMETRY:p.setBytes(n,Base64.getDecoder().decode(v));break;
            case DATE:
                if(PostgresDate.isColumn(col))p.setObject(n,LocalDate.parse(v));
                else p.setDate(n,java.sql.Date.valueOf(v));
                break;
            case DATETIME:case TIMESTAMP:
                if(PostgresTimestamp.isColumn(col))p.setObject(n,PostgresTimestamp.localTime(v));
                else if((settings.product==TargetProduct.POSTGRESQL||settings.product==TargetProduct.MYSQL
                        ||settings.product==TargetProduct.KINGBASE)&&OracleDate.isColumn(col))p.setObject(n,OracleDate.localTime(v));
                else p.setTimestamp(n,Timestamp.valueOf(v));
                break;
            case JSON:if(mysql()||dm()||db2()||settings.product==TargetProduct.H2)p.setString(n,JsonValues.text(v));else p.setObject(n,JsonValues.text(v),Types.OTHER);break;
            case TIME:if(dm())p.setString(n,DmStorage.interval(v));else if(mysql()||db2()||settings.product==TargetProduct.H2)p.setString(n,v);else p.setObject(n,v,Types.OTHER);break;
            default:p.setString(n,v);
        }
    }
    private void image(TableSchema table,List<Cell> row){if(row==null||row.size()!=table.columns.size())throw new IllegalArgumentException("ROW_WIDTH_INVALID");for(Cell cell:row)if(cell==null||!cell.present)throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");}
    private void insert(Connection c,TableSchema table,List<Cell> row,String rowId)throws Exception{
        image(table,row);List<String> columns=table.columns.stream().map(col->q(col.name)).collect(Collectors.toList());if(table.keyless())columns.add(q(ROW_ID));
        try(PreparedStatement p=c.prepareStatement("INSERT INTO "+table(table)+" ("+String.join(",",columns)+") VALUES ("+String.join(",",Collections.nCopies(columns.size(),"?"))+")")){
            for(int i=0;i<row.size();i++)bind(p,i+1,table.columns.get(i),row.get(i));if(table.keyless()){requireRowId(rowId);p.setString(row.size()+1,rowId);}if(p.executeUpdate()!=1)throw new IllegalStateException("TARGET_INSERT_COUNT_MISMATCH");
        }
    }
    private void requireRowId(String id){if(id==null||!id.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("ROW_IDENTITY_REQUIRED");}
    private void repairProduct(){
        if(settings.tableRoutes.stream().anyMatch(rule->rule.shardBucket()!=null))
            throw new IllegalArgumentException("SHARD_BUCKET_REPAIR_REQUIRES_PLAN");
        if(settings.product!=TargetProduct.H2&&settings.product!=TargetProduct.MYSQL&&settings.product!=TargetProduct.POSTGRESQL)throw new IllegalArgumentException("REPAIR_TARGET_PROFILE_UNVERIFIED");}
    private boolean repairStorageExists(Connection c)throws SQLException{
        try(ResultSet tables=c.getMetaData().getTables(mysql()?settings.metadataSchema:c.getCatalog(),
                mysql()?null:settings.metadataSchema,metadataName("repair"),new String[]{"TABLE"})){
            while(tables.next())if(metadataName("repair").equals(tables.getString("TABLE_NAME")))return true;
            return false;
        }
    }
    /** Explicit preparation creates only receipts, never missing job/table/ownership metadata. */
    public void prepareRepair()throws Exception{
        repairProduct();try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){
            c.setAutoCommit(false);locked(c,null);
            ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("repair")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,plan_id VARCHAR(36) NOT NULL,table_id VARCHAR(64) NOT NULL,plan_hash VARCHAR(64) NOT NULL,before_root VARCHAR(64) NOT NULL,after_root VARCHAR(64) NOT NULL,schema_hash VARCHAR(64) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),transaction_hash VARCHAR(64),deleted_rows BIGINT NOT NULL,inserted_rows BIGINT NOT NULL,actor VARCHAR(128) NOT NULL,request_hash VARCHAR(64) NOT NULL,committed_at VARCHAR(40) NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,plan_id,table_id))"+(mysql()?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin":""));
            locked(c,null);validateRepairStorage(c);guard.verify();c.commit();
        }
    }
    private void validateRepairStorage(Connection c)throws SQLException{
        try(Statement sql=c.createStatement();ResultSet rows=sql.executeQuery("SELECT pipeline_id,subscription_id,plan_id,table_id,plan_hash,before_root,after_root,schema_hash,epoch,stream_seq,transaction_id,transaction_hash,deleted_rows,inserted_rows,actor,request_hash,committed_at FROM "+metadata("repair")+" WHERE 1=0")){
            ResultSetMetaData m=rows.getMetaData();if(m.getColumnCount()!=17)throw new IllegalStateException("REPAIR_RECEIPT_SHAPE_INVALID");
            int[] lengths={128,128,36,64,64,64,64,64,0,0,512,64,0,0,128,64,40};for(int i=0;i<lengths.length;i++)if(lengths[i]==0?m.getColumnType(i+1)!=Types.BIGINT:m.getColumnType(i+1)!=Types.VARCHAR||m.getPrecision(i+1)<lengths[i])throw new IllegalStateException("REPAIR_RECEIPT_SHAPE_INVALID");
        }
        Map<Short,String> primary=new TreeMap<>();try(ResultSet keys=c.getMetaData().getPrimaryKeys(mysql()?settings.metadataSchema:c.getCatalog(),mysql()?null:settings.metadataSchema,metadataName("repair"))){while(keys.next())primary.put(keys.getShort("KEY_SEQ"),keys.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));}if(!new ArrayList<>(primary.values()).equals(Arrays.asList("pipeline_id","subscription_id","plan_id","table_id")))throw new IllegalStateException("REPAIR_RECEIPT_PRIMARY_KEY_INVALID");
        if(mysql())try(PreparedStatement p=c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?,?,?)")){p.setString(1,settings.metadataSchema);p.setString(2,metadataName("job"));p.setString(3,metadataName("table"));p.setString(4,metadataName("repair"));try(ResultSet r=p.executeQuery()){int count=0;while(r.next()){count++;if(!"InnoDB".equalsIgnoreCase(r.getString(1)))throw new IllegalStateException("REPAIR_RECEIPT_ENGINE_INVALID");}if(count!=3)throw new IllegalStateException("SINK_METADATA_TABLES_MISSING");}}
    }
    public void checkRepairDependencies(TableSchema table,Checkpoint expected)throws Exception{
        repairProduct();try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){c.setAutoCommit(false);Checkpoint actual=locked(c,expected.epoch);if(!Codec.encode(actual).equals(Codec.encode(expected)))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");RepairDependencies.verify(c,settings.product,destination(table),targetName(table),table(table));validateShape(c,table);c.rollback();}
    }

    public record UniqueCheck(String tableId, String schema, String table, String sourceIndex, List<String> columns,
                              String state, Long duplicateGroups, Long conflictingRows) {}

    public record UniqueRestoreObservation(String schema, String table, List<String> columns, String ordinaryIndex,
                                           String proposedConstraint, String physicalHash, long rows, String root) {}

    public UniqueRestoreObservation planUniqueRestoration(Checkpoint expected, TableSchema model, String sourceIndex,
                                                          PausedRepairFence fence, RepairProbe probe,
                                                          int rowBytes, long maximumMillis) throws Exception {
        if (settings.product != TargetProduct.POSTGRESQL || expected == null) {
            throw new IllegalArgumentException("UNIQUE_RESTORE_TARGET_PROFILE_UNSUPPORTED");
        }
        IndexPolicy.Decision index = uniqueRestorationIndex(model, sourceIndex);
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, maximumMillis)) {
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            try (JdbcTargetRead reader = new JdbcTargetRead(c, model, settings.product, validationSql(model),
                    rowBytes, maximumMillis, connection -> {
                        uniqueRestoreSession(connection, maximumMillis);
                        lockUniqueTable(connection, model, "SHARE");
                        verifyUniqueRestoreTarget(connection, expected, model, false);
                    })) {
                UniqueRestoreObservation observation = observeUniqueRestore(c, model, index, scanRepair(reader, probe));
                reader.verify();
                fence.verify();
                guard.verify();
                return observation;
            }
        }
    }

    static void verifyDmLayoutBusinessShape(Connection connection, Settings settings, TableSchema table) throws Exception {
        if (settings.product != TargetProduct.DM) throw new IllegalArgumentException("DM_TARGET_MIGRATION_PROFILE_UNSUPPORTED");
        try (var detached = new JdbcSink(settings, OpenMode.DETACHED)) { detached.validateShape(connection, table); }
    }

    static JdbcSink reviewedMysqlDdl(Settings settings,Connection c)throws Exception{
        if(settings.product!=TargetProduct.POSTGRESQL||!"PostgreSQL".equals(c.getMetaData().getDatabaseProductName()))
            throw new IllegalStateException("MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED");
        JdbcSink sink=new JdbcSink(settings,OpenMode.DETACHED);
        sink.skipAware=sink.skipColumns(c,false)==2;
        return sink;
    }

    JdbcMysqlSchemaMigration.Destination lockReviewedMysqlDdl(Connection c,TableSchema before,TableSchema after,
                                JdbcMysqlSchemaMigration.IndexChange index,Journal.SnapshotState original,
                                long sequence,boolean applying,boolean split,boolean completed)throws Exception{
        TableSchema table=completed?after:before;
        if(routing.shards(table)!=null||routing.bucket(table)!=null)
            throw new IllegalStateException("HASH_SHARD_SCHEMA_MIGRATION_REQUIRES_PLAN");
        if(settings.product!=TargetProduct.POSTGRESQL||!includes(table)||table.primaryKey.isEmpty())
            throw new IllegalStateException("MYSQL_DDL_TARGET_SCOPE_INVALID");
        Checkpoint target=locked(c,null);
        if(target.sequence!=sequence||target.skipOperation!=null)
            throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
        lockUniqueTable(c,table,applying?"ACCESS EXCLUSIVE":"ACCESS SHARE");
        SnapshotCheckpoint snapshot=snapshotCheckpoint(c,table);
        if(!"COMPLETE".equals(snapshot.state)||!original.snapshotId.equals(snapshot.snapshotId)
                ||original.rows!=snapshot.rows||original.nextPart!=snapshot.nextPart)
            throw new IllegalStateException("MYSQL_DDL_SNAPSHOT_INCOMPLETE");
        validateShape(c,table);
        if(applying)RepairDependencies.verify(c,settings.product,destination(table),targetName(table),table(table));
        IndexPolicy.Decision projection=null,renamed=null;
        String indexIdentity=null;
        if(index!=null){
            if(index.renameTo()!=null){
                projection=reviewedIndexProjection(before,index.name());
                renamed=reviewedIndexProjection(after,index.renameTo());
                if(projection.targetName.equals(renamed.targetName)||projection.unique!=renamed.unique
                        ||!projection.columns.equals(renamed.columns)||!projection.action.equals(renamed.action))
                    throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
                indexIdentity=verifyReviewedIndex(c,table,completed?renamed:projection,true);
                verifyReviewedIndex(c,table,completed?projection:renamed,false);
            }else{
                projection=reviewedIndexProjection(index.drop()?before:after,index.name());
                verifyReviewedIndex(c,table,projection,completed!=index.drop());
            }
        }else if(completed)verifyReviewedColumn(c,table);
        String identity=split?",(SELECT system_identifier::text FROM pg_control_system()),"
                +"(SELECT oid::text FROM pg_database WHERE datname=current_database())":"";
        try(PreparedStatement query=c.prepareStatement(
                "SELECT oid::text,pg_relation_filenode(oid)::text"+identity
                +" FROM pg_class WHERE oid=to_regclass(?) AND relkind='r' AND relpersistence='p'")){
            query.setString(1,table(table));
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next()||rows.getString(2)==null)throw new IllegalStateException("MYSQL_DDL_TARGET_RELATION_REQUIRED");
                var cut=new ArrayList<>(Arrays.asList(rows.getString(1),rows.getString(2),target.transactionId,target.transactionHash));
                if(split){
                    cut.add(rows.getString(3));
                    cut.add(rows.getString(4));
                }
                if(indexIdentity!=null)cut.add(indexIdentity);
                return new JdbcMysqlSchemaMigration.Destination(table(table),Codec.sha256(Codec.encode(cut)),projection,renamed);
            }
        }
    }

    record GaussDdlDestination(String relation, String identity, IndexPolicy.Decision index,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               io.github.rivomesh.GaussDbDdlBatch.Rows constantRows,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String defaultBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String varcharBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String dropBeforeHash) {}

    GaussDdlDestination reviewGaussDdl(Connection c, TableSchema before, TableSchema after,
                                      Journal.SnapshotState original, long sequence, boolean applying,
                                      boolean completed, io.github.rivomesh.GaussDbDdlBatch.Change change,
                                      io.github.rivomesh.GaussDbDdlBatch.Rows sourceRows, GaussDdlDestination approved) throws Exception {
        if (routing.shards(before) != null || routing.bucket(before) != null || !includes(before)
                || before.primaryKey.size() != 1)
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_SCOPE_INVALID");
        Checkpoint target = locked(c,null);
        if (target.sequence != sequence || target.skipOperation != null)
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
        lockUniqueTable(c,before,applying ? "ACCESS EXCLUSIVE" : "ACCESS SHARE");
        SnapshotCheckpoint snapshot = snapshotCheckpoint(c,completed ? after : before);
        if (!"COMPLETE".equals(snapshot.state) || !original.snapshotId.equals(snapshot.snapshotId)
                || original.rows != snapshot.rows || original.nextPart != snapshot.nextPart)
            throw new IllegalStateException("GAUSSDB_DDL_SNAPSHOT_INCOMPLETE");
        validateShape(c,completed ? after : before);
        IndexPolicy.Decision projection = null;
        io.github.rivomesh.GaussDbDdlBatch.Rows constantRows = null;
        String defaultBeforeHash = null;
        String varcharBeforeHash = null;
        String dropBeforeHash = null;
        if (change.columnDefault() != null) {
            String expression = gaussDdlColumnDefault(c,before,change.column());
            if (completed) {
                verifyGaussDefault(change.columnDefault(),expression);
                defaultBeforeHash = approved.defaultBeforeHash();
            } else defaultBeforeHash = Codec.sha256(Codec.encode(expression));
        } else if (change.varcharWidening()) {
            String evidence = gaussDdlVarcharEvidence(c,completed ? after : before,change,completed);
            varcharBeforeHash = completed ? approved.varcharBeforeHash() : evidence;
        } else if (change.columnRemoval()) {
            dropBeforeHash = completed ? approved.dropBeforeHash() : gaussDdlDropEvidence(c,before,change.column());
        } else {
            if (!change.nullableAddition() && !change.constantAddition())
                projection = reviewGaussDdlIndex(c,before,after,change,completed);
            var targetData = io.github.rivomesh.GaussDbDdlBatch.rows(c,table(before),before.primaryKey.getFirst(),change,completed);
            if ((!change.constantAddition() || sourceRows != null) && !targetData.equals(sourceRows))
                throw new IllegalStateException("GAUSSDB_DDL_BACKFILL_UNVERIFIED");
            if (change.constantAddition()) constantRows = targetData;
            if (completed) verifyGaussDdlColumn(c,after,change);
        }
        try (var query = c.prepareStatement("""
                SELECT oid::text,(SELECT system_identifier::text FROM pg_control_system()),
                       (SELECT oid::text FROM pg_database WHERE datname=current_database())
                FROM pg_class WHERE oid=to_regclass(?) AND relkind='r' AND relpersistence='p' AND NOT relispartition
                """)) {
            query.setString(1,table(before));
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("GAUSSDB_DDL_TARGET_SCOPE_INVALID");
                var identity = Arrays.asList(row.getString(1),row.getString(2),row.getString(3),
                        target.transactionId,target.transactionHash);
                return new GaussDdlDestination(table(before),Codec.sha256(Codec.encode(identity)),projection,constantRows,
                        defaultBeforeHash,varcharBeforeHash,dropBeforeHash);
            }
        }
    }

    private IndexPolicy.Decision reviewGaussDdlIndex(Connection c, TableSchema before, TableSchema after,
                                                     io.github.rivomesh.GaussDbDdlBatch.Change change,
                                                     boolean completed) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass(?) AND conname=?),
                       EXISTS(SELECT 1 FROM pg_index i JOIN pg_attribute a
                                ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                              WHERE i.indrelid=to_regclass(?) AND i.indisunique
                                AND i.indnkeyatts=1 AND a.attname=?)
                """)) {
            query.setString(1, table(before));
            query.setString(2, change.formerConstraint());
            query.setString(3, table(before));
            query.setString(4, change.baseColumn());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1) || row.getBoolean(2))
                    throw new IllegalStateException("GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED");
            }
        }
        var indexModel = Codec.decode(Codec.encode(after),TableSchema.class);
        var newIndex = new TableSchema.Index();
        newIndex.name=change.index();
        newIndex.columns.add(change.column());
        newIndex.unique=true;
        indexModel.indexes.add(newIndex);
        IndexPolicy.Decision projection = IndexPolicy.plan(indexModel,settings.product,settings.uniquePolicy)
                .getLast();
        verifyReviewedIndex(c, before, projection, completed);
        return projection;
    }

    private void verifyGaussDdlColumn(Connection c, TableSchema after,
                                      io.github.rivomesh.GaussDbDdlBatch.Change change) throws Exception {
        try (var query = c.prepareStatement("""
                SELECT a.attnotnull, a.attgenerated='' AND a.attidentity='',
                       col_description(a.attrelid,a.attnum), pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a
                LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND NOT a.attisdropped
                """)) {
            query.setString(1, table(after));
            query.setString(2, change.column());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1) == change.nullableAddition() || !row.getBoolean(2)
                        || !Objects.equals(change.comment(),row.getString(3))
                        || !gaussDdlDefaultMatches(change.defaultInteger(),row.getString(4)))
                    throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
            }
        }
    }

    private static boolean gaussDdlDefaultMatches(Long value, String expression) {
        if (value == null || expression == null) return value == null && expression == null;
        String expected = value.toString();
        return expression.equals(expected) || expression.equals("("+expected+")::bigint")
                || expression.equals("'"+expected+"'::bigint") || expression.equals("'"+expected+"'::integer")
                || expression.equals("'"+expected+"'::smallint") || expression.equals("("+expected+")");
    }

    private String gaussDdlColumnDefault(Connection c, TableSchema table, String column) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.atttypid IN (20,21,23)
                """)) {
            query.setString(1,table(table));
            query.setString(2,column);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED");
                return row.getString(1);
            }
        }
    }

    private static void verifyGaussDefault(io.github.rivomesh.GaussDbDdlBatch.ColumnDefault change, String expression) {
        Long value = change.integerValue() == null ? null : Long.valueOf(change.integerValue());
        if (!gaussDdlDefaultMatches(value,expression))
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private String gaussDdlVarcharEvidence(Connection c, TableSchema table, io.github.rivomesh.GaussDbDdlBatch.Change change,
                                           boolean widened) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT a.atttypmod,col_description(a.attrelid,a.attnum),
                       a.attnum,a.attcollation::text,pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.atttypid=1043
                """)) {
            query.setString(1,table(table));
            query.setString(2,change.column());
            try (var row = query.executeQuery()) {
                long modifier = table.columns.get(table.column(change.column())).length+4;
                if (!row.next() || row.getInt(1)!=modifier || widened && change.comment()!=null
                        && !change.comment().equals(row.getString(2)))
                    throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
                return Codec.sha256(Codec.encode(Arrays.asList(row.getInt(1),row.getString(2),row.getInt(3),
                        row.getString(4),row.getString(5))));
            }
        }
    }

    String gaussDdlDropEvidence(Connection c, TableSchema table, String column) throws SQLException {
        String oid = RepairDependencies.verifyPostgresRelation(c,destination(table),targetName(table));
        RepairDependencies.postgresTruncateForeignKeys(c,oid,Set.of());
        try (var query = c.prepareStatement("""
                SELECT a.attnum,a.atttypid::text,a.atttypmod,a.attnotnull,a.attcollation::text,
                       pg_get_expr(d.adbin,d.adrelid),col_description(a.attrelid,a.attnum),
                       EXISTS(SELECT 1 FROM pg_catalog.pg_depend dep
                              WHERE dep.refclassid='pg_catalog.pg_class'::regclass AND dep.refobjid=a.attrelid
                                AND dep.refobjsubid=a.attnum
                                AND NOT (dep.classid='pg_catalog.pg_attrdef'::regclass AND dep.objid=coalesce(d.oid,0::oid)))
                FROM pg_catalog.pg_attribute a
                LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=?::oid AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.attacl IS NULL
                """)) {
            query.setString(1,oid);
            query.setString(2,column);
            try (var row = query.executeQuery()) {
                // RESTRICT still removes indexes and constraints owned by the same table.
                if (!row.next() || row.getBoolean(8))
                    throw new IllegalStateException("GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
                return Codec.sha256(Codec.encode(Arrays.asList(row.getInt(1),row.getString(2),row.getInt(3),
                        row.getBoolean(4),row.getString(5),row.getString(6),row.getString(7))));
            }
        }
    }

    void applyGaussDdl(Connection c, TableSchema before, TableSchema after, GaussDdlDestination destination,
                       io.github.rivomesh.GaussDbDdlBatch.Change change) throws Exception {
        RepairDependencies.verify(c,settings.product,destination(before),targetName(before),table(before));
        String table = table(before), column = q(change.column());
        if (change.columnRemoval()) {
            try (var sql = c.createStatement()) {
                sql.execute("ALTER TABLE ONLY " + table + " DROP COLUMN " + column + " RESTRICT");
            }
            validateShape(c,after);
            updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        if (change.varcharWidening()) {
            try (var sql = c.createStatement()) {
                sql.execute("SET LOCAL standard_conforming_strings TO on");
                sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + column + " TYPE " + type(after.columns.get(after.column(change.column()))));
                if (change.comment()!=null)
                    sql.execute("COMMENT ON COLUMN " + table + "." + column + " IS '" + change.comment().replace("'","''") + "'");
            }
            gaussDdlVarcharEvidence(c,after,change,true);
            validateShape(c,after);
            updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        if (change.columnDefault() != null) {
            String value = change.columnDefault().integerValue();
            try (var sql = c.createStatement()) {
                sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + column
                        + (value == null ? " DROP DEFAULT" : " SET DEFAULT '"+value+"'"));
            }
            verifyGaussDefault(change.columnDefault(),gaussDdlColumnDefault(c,after,change.column()));
            validateShape(c,after);
            updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        try (var sql = c.createStatement()) {
            sql.execute("SET LOCAL standard_conforming_strings TO on");
            String defaultClause = change.constantAddition() ? " DEFAULT ("+change.defaultInteger()+")::bigint NOT NULL" : "";
            sql.execute("ALTER TABLE ONLY " + table + " ADD COLUMN " + column + " " + type(after.columns.getLast())+defaultClause);
            if (!change.nullableAddition() && !change.constantAddition()) {
                sql.executeUpdate("UPDATE ONLY " + table + " SET " + column + "=pg_catalog.translate(" + q(change.baseColumn())
                        + ",'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')");
                sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + column + " SET NOT NULL");
            }
            if (change.comment() != null) {
                sql.execute("COMMENT ON COLUMN " + table + "." + column + " IS '"
                        + change.comment().replace("'","''") + "'");
            }
        }
        if (destination.index() != null) {
            createIndexes(c,after,List.of(destination.index()));
            verifyReviewedIndex(c,after,destination.index(),true);
        }
        verifyGaussDdlColumn(c,after,change);
        validateShape(c,after);
        updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    boolean reviewedMysqlDdlApplied(Connection c,TableSchema before,TableSchema after)throws SQLException{
        try(PreparedStatement query=c.prepareStatement("SELECT schema_version,schema_hash FROM "+metadata("table")
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id=?"+forUpdate())){
            query.setString(1,settings.pipelineId);
            query.setString(2,settings.id);
            query.setString(3,before.id);
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
                int version=rows.getInt(1);
                TableSchema expected=version==after.version?after:before;
                if(version!=expected.version||!Codec.sha256(Codec.encode(expected)).equals(rows.getString(2)))
                    throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
                return version==after.version;
            }
        }
    }

    private IndexPolicy.Decision reviewedIndexProjection(TableSchema table,String name){
        var projection=IndexPolicy.plan(table,settings.product,settings.uniquePolicy).stream()
                .filter(decision->name.equals(decision.sourceName)).findFirst()
                .orElseThrow(()->new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN"));
        if(!List.of("CREATE","DOWNGRADE_UNIQUE").contains(projection.action))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        return projection;
    }

    private String verifyReviewedIndex(Connection c,TableSchema table,IndexPolicy.Decision index,boolean present)throws SQLException{
        String name=q(destination(table))+"."+q(index.targetName);
        if(!present){
            try(PreparedStatement query=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
                query.setString(1,name);
                try(ResultSet rows=query.executeQuery()){
                    if(!rows.next()||rows.getBoolean(1))throw new IllegalStateException("MYSQL_DDL_TARGET_INDEX_EXISTS");
                }
            }
            return null;
        }
        String sql="""
                SELECT i.indisunique,i.indisvalid AND i.indisready AND i.indislive,i.indnkeyatts,i.indnatts,
                       am.amname,i.indexprs IS NULL AND i.indpred IS NULL,
                       ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
                             JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum ORDER BY k.ord),
                       NOT EXISTS(SELECT 1 FROM unnest(i.indoption) AS option(bits) WHERE option.bits<>0),
                       cls.oid::text,pg_relation_filenode(cls.oid)::text,
                       NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conindid=i.indexrelid)
                FROM pg_index i JOIN pg_class cls ON cls.oid=i.indexrelid JOIN pg_am am ON am.oid=cls.relam
                WHERE i.indexrelid=to_regclass(?) AND i.indrelid=to_regclass(?)
                """;
        try(PreparedStatement query=c.prepareStatement(sql)){
            query.setString(1,name);
            query.setString(2,table(table));
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next()||rows.getBoolean(1)!=index.unique||!rows.getBoolean(2)
                        ||rows.getInt(3)!=index.columns.size()||rows.getInt(4)!=index.columns.size()
                        ||!"btree".equals(rows.getString(5))||!rows.getBoolean(6)
                        ||!index.columns.equals(Arrays.asList((String[])rows.getArray(7).getArray()))||!rows.getBoolean(8)
                        ||rows.getString(10)==null||!rows.getBoolean(11))
                    throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
                return rows.getString(9)+":"+rows.getString(10);
            }
        }
    }

    private void verifyReviewedColumn(Connection c,TableSchema table)throws SQLException{
        var column=table.columns.getLast();
        String expected=type(column).toLowerCase(Locale.ROOT).replace("decimal(","numeric(");
        try(PreparedStatement query=c.prepareStatement("SELECT format_type(atttypid,atttypmod),"
                +"NOT attnotnull AND NOT atthasdef AND attgenerated='' AND attidentity='' "
                +"FROM pg_attribute WHERE attrelid=to_regclass(?) AND attname=? AND NOT attisdropped")){
            query.setString(1,table(table));
            query.setString(2,column.name);
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next()||!expected.equals(rows.getString(1))||!rows.getBoolean(2))
                    throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
            }
        }
    }

    void applyReviewedMysqlDdl(Connection c,TableSchema before,TableSchema after,
                               JdbcMysqlSchemaMigration.IndexChange change,JdbcMysqlSchemaMigration.Destination destination)throws Exception{
        IndexPolicy.Decision index=destination.index(),renamed=destination.renamedIndex();
        if(index==null){
            TableSchema.Column added=after.columns.getLast();
            try(Statement statement=c.createStatement()){
                statement.execute("ALTER TABLE ONLY "+table(before)+" ADD COLUMN "+q(added.name)+" "+type(added));
            }
        }else if(renamed!=null){
            String identity=verifyReviewedIndex(c,before,index,true);
            try(Statement statement=c.createStatement()){
                statement.execute("ALTER INDEX "+q(destination(before))+"."+q(index.targetName)+" RENAME TO "+q(renamed.targetName));
            }
            if(!identity.equals(verifyReviewedIndex(c,after,renamed,true)))
                throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
        }else if(change.drop()){
            try(Statement statement=c.createStatement()){
                statement.execute("DROP INDEX "+q(destination(before))+"."+q(index.targetName));
            }
        }else createIndexes(c,after,List.of(index));
        if(change!=null)verifyReviewedIndex(c,after,index,renamed==null&&!change.drop());
        validateShape(c,after);
        updateMigratedSchema(c,before,after,"MYSQL_DDL_TARGET_CUT_CHANGED");
    }

    private void updateMigratedSchema(Connection c, TableSchema before, TableSchema after, String conflict) throws SQLException {
        if(sql(c,"UPDATE "+metadata("table")+" SET schema_version=?,schema_hash=?"
                        +" WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND schema_version=? AND schema_hash=?",
                after.version,Codec.sha256(Codec.encode(after)),settings.pipelineId,settings.id,before.id,
                before.version,Codec.sha256(Codec.encode(before)))!=1)
            throw new IllegalStateException(conflict);
    }

    public record UniqueRestoreExecution(UniqueRestoreOperation.Receipt receipt, boolean replayed) {}

    @FunctionalInterface
    public interface CheckUniqueApproval {
        void verify(UniqueRestoreObservation observed) throws Exception;
    }

    public UniqueRestoreExecution replayUniqueRestoration(TableSchema model, UniqueRestoreOperation.Approval approval,
                                                         long maximumMillis) throws Exception {
        verifyUniqueRestoreScope(model, approval);
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, maximumMillis)) {
            c.setAutoCommit(false);
            uniqueRestoreSession(c, maximumMillis);
            locked(c, null);
            UniqueRestoreOperation.Receipt receipt = priorUniqueRestore(c, model, approval);
            guard.verify();
            c.rollback();
            return receipt == null ? null : new UniqueRestoreExecution(receipt, true);
        }
    }

    /** Cut, target checkpoint, table DDL and native operation receipt share one PostgreSQL transaction. */
    public UniqueRestoreExecution executeUniqueRestoration(JdbcJournal journal, PipelineValidationBarrier.Certificate cut,
                                                           TableSchema model, UniqueRestoreOperation.Approval approval,
                                                           RepairProbe probe, int rowBytes, long maximumMillis,
                                                           CheckUniqueApproval checkApproval) throws Exception {
        verifyUniqueRestoreScope(model, approval);
        if (!settings.url.equals(journal.settings.url) || !settings.driver.equals(journal.settings.driver)
                || !settings.pipelineId.equals(journal.settings.pipelineId)) {
            throw new IllegalStateException("UNIQUE_RESTORE_SHARED_DATABASE_REQUIRED");
        }
        Checkpoint expected = cut.targetCheckpoints.get(settings.id);
        if (expected == null) throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
        IndexPolicy.Decision index = uniqueRestorationIndex(model, approval.sourceIndex());
        UniqueRestoreExecution acknowledged = null;
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, maximumMillis)) {
            // A waiter must see the previous commit after acquiring the journal/target lock pair.
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            uniqueRestoreSession(c, maximumMillis);
            Map<String,Object> job = journal.locked(c);
            locked(c, null);
            UniqueRestoreOperation.Receipt prior = priorUniqueRestore(c, model, approval);
            if (prior != null) {
                guard.verify();
                c.rollback();
                return new UniqueRestoreExecution(prior, true);
            }
            requireUniqueRestoreCut(c, journal, job, cut);
            lockUniqueTable(c, model, "ACCESS EXCLUSIVE");
            verifyUniqueRestoreTarget(c, expected, model, true);
            PostgresUniqueRestoreEvidence.requireSafeDdlSession(c);
            try (JdbcTargetRead reader = new JdbcTargetRead(c, model, settings.product, validationSql(model),
                    rowBytes, maximumMillis, connection -> guard.verify())) {
                UniqueRestoreObservation observed = observeUniqueRestore(c, model, index, scanRepair(reader, probe));
                checkApproval.verify(observed);
                try (Statement sql = c.createStatement()) {
                    List<String> keys = observed.columns.stream().map(this::q).toList();
                    sql.execute("ALTER TABLE ONLY " + table(model) + " ADD CONSTRAINT " + q(observed.proposedConstraint)
                            + " UNIQUE NULLS DISTINCT (" + String.join(",", keys) + ") NOT DEFERRABLE");
                }
                String nativeHash = PostgresUniqueRestoreEvidence.restoredConstraint(c, observed.schema, observed.table,
                        observed.proposedConstraint, observed.columns);
                UniqueRestoreOperation.Receipt receipt = new UniqueRestoreOperation.Receipt(approval, observed.schema,
                        observed.table, observed.columns, observed.proposedConstraint, nativeHash, java.time.Instant.now().toString());
                new PostgresUniqueRestoreLedger(settings.metadataSchema).insert(c, receipt);
                reader.verify();
                guard.verify();
                checkApproval.verify(observed);
                guard.verify();
                try {
                    c.commit();
                    acknowledged = new UniqueRestoreExecution(receipt, false);
                } catch (SQLException uncertain) {
                    throw new IllegalStateException("UNIQUE_RESTORE_COMMIT_UNKNOWN");
                }
            }
        } catch (Exception failure) {
            if (acknowledged == null) throw failure;
        }
        return acknowledged;
    }

    private void requireUniqueRestoreCut(Connection c, JdbcJournal journal, Map<String,Object> job,
                                         PipelineValidationBarrier.Certificate cut) throws Exception {
        PausedRepairFence.requireCut(job, cut);
        if (!settings.fingerprint.equals(cut.fingerprint) || !settings.fingerprint.equals(job.get("fingerprint"))) {
            throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
        }
        Journal.Subscription state = journal.subscription(c, settings.id, true);
        String sequence = Long.toString(cut.sequence);
        Map<String,Object> progress = journal.deliveryProgress(c);
        if (state.acknowledged != cut.sequence || !"RUNNING".equals(state.state)
                || !sequence.equals(progress.get("capturedSequence"))
                || !(progress.get("subscriptions") instanceof Map<?,?> all) || all.size() != 1
                || !(all.get(settings.id) instanceof Map<?,?> sub) || !sequence.equals(sub.get("safeCoveredSequence"))) {
            throw new IllegalStateException("UNIQUE_RESTORE_TARGET_NOT_AT_CUT");
        }
        if (sub.get("firstSkippedSequence") != null || sub.get("firstSourceExclusionAfterSequence") != null) {
            throw new IllegalStateException("UNIQUE_RESTORE_EXCLUSIONS_RECORDED");
        }
    }

    private void verifyUniqueRestoreScope(TableSchema model, UniqueRestoreOperation.Approval approval) {
        if (settings.product != TargetProduct.POSTGRESQL || !settings.pipelineId.equals(approval.pipelineId())
                || !settings.id.equals(approval.targetId()) || !settings.generation.equals(approval.generation())
                || !settings.fingerprint.equals(approval.fingerprint()) || !model.id.equals(approval.tableId())
                || !includes(model)) throw new IllegalStateException("UNIQUE_RESTORE_SCOPE_INVALID");
    }

    private UniqueRestoreOperation.Receipt priorUniqueRestore(Connection c, TableSchema model,
                                                              UniqueRestoreOperation.Approval approval) throws Exception {
        UniqueRestoreOperation.Receipt receipt = new PostgresUniqueRestoreLedger(settings.metadataSchema).find(c, approval);
        if (receipt == null) return null;
        IndexPolicy.Decision index = uniqueRestorationIndex(model, approval.sourceIndex());
        lockUniqueTable(c, model, "ACCESS SHARE");
        if (!destination(model).equals(receipt.schema()) || !targetName(model).equals(receipt.table())
                || !constraintName(index).equals(receipt.constraint()) || !index.columns.equals(receipt.columns())
                || !"COMPLETE".equals(snapshotCheckpoint(c, model).state)
                || !receipt.nativeSha256().equals(PostgresUniqueRestoreEvidence.restoredConstraint(c,
                        receipt.schema(), receipt.table(), receipt.constraint(), receipt.columns()))) {
            throw new IllegalStateException("UNIQUE_RESTORE_NATIVE_CONSTRAINT_CHANGED");
        }
        return receipt;
    }

    private void uniqueRestoreSession(Connection c, long maximumMillis) throws Exception {
        try (Statement sql = c.createStatement()) {
            sql.execute("SET LOCAL search_path TO pg_catalog");
            sql.execute("SET LOCAL row_security TO off");
            sql.execute("SET LOCAL statement_timeout TO " + maximumMillis);
            sql.execute("SET LOCAL idle_in_transaction_session_timeout TO " + maximumMillis);
            sql.execute("SET LOCAL lock_timeout TO '2s'");
        }
    }

    private void lockUniqueTable(Connection c, TableSchema model, String lock) throws SQLException {
        try (Statement sql = c.createStatement()) {
            sql.execute("LOCK TABLE ONLY " + table(model) + " IN " + lock + " MODE");
        }
    }

    private void verifyUniqueRestoreTarget(Connection c, Checkpoint expected, TableSchema model,
                                           boolean lockOwnership) throws Exception {
        Checkpoint actual = locked(c, expected.epoch);
        if (!Codec.encode(actual).equals(Codec.encode(expected))) {
            throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
        }
        if (lockOwnership) {
            TargetOwnership.lockAndVerify(c, destination(model), targetName(model), settings.pipelineId, settings.id, settings.generation,ownershipTable());
        }
        if (!"COMPLETE".equals(snapshotCheckpoint(c, model).state)) {
            throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");
        }
        verifyUniqueReviewTable(c, model);
    }

    private UniqueRestoreObservation observeUniqueRestore(Connection c, TableSchema model, IndexPolicy.Decision index,
                                                          RepairProbe.Result rows) throws Exception {
        String schema = destination(model);
        String constraint = constraintName(index);
        String physicalHash = PostgresUniqueRestoreEvidence.observe(c, schema, model, targetName(model), index, constraint);
        if (uniqueConflicts(c, model, index, schema, table(model)).duplicateGroups() != 0) {
            throw new IllegalStateException("UNIQUE_RESTORE_DUPLICATES_FOUND");
        }
        return new UniqueRestoreObservation(schema, targetName(model), index.columns, index.targetName, constraint,
                physicalHash, rows.rows, rows.root);
    }

    private IndexPolicy.Decision uniqueRestorationIndex(TableSchema model, String sourceIndex) {
        return uniqueReviewPlans(model).stream()
                .filter(candidate -> candidate.sourceName.equals(sourceIndex) && "DOWNGRADE_UNIQUE".equals(candidate.action))
                .findFirst().orElseThrow(() -> new IllegalStateException("UNIQUE_RESTORE_INDEX_UNSUPPORTED"));
    }

    static String constraintName(IndexPolicy.Decision index) {
        return "rm_u_" + index.targetName.substring("rm_".length());
    }

    /** The caller holds the cut's journal fence. The PostgreSQL transaction only reads and takes locks. */
    public List<UniqueCheck> reviewUniqueConstraints(Checkpoint expected, List<TableSchema> tables,
                                                   PausedRepairFence fence, long maximumMillis) throws Exception {
        if (settings.product != TargetProduct.POSTGRESQL || expected == null || maximumMillis < 1000
                || maximumMillis > 120000 || tables.isEmpty() || tables.size() > 100) {
            throw new IllegalArgumentException("UNIQUE_REVIEW_SCOPE_INVALID");
        }
        Map<TableSchema,List<IndexPolicy.Decision>> plans = new LinkedHashMap<>();
        int planned = 0;
        for (TableSchema model : tables) {
            List<IndexPolicy.Decision> candidates = uniqueReviewPlans(model);
            planned += candidates.size();
            if (planned > 128) throw new IllegalStateException("UNIQUE_REVIEW_INDEX_LIMIT");
            if (!candidates.isEmpty()) plans.put(model, candidates);
        }
        List<UniqueCheck> results = new ArrayList<>();
        fence.verify();
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, maximumMillis)) {
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            try (Statement statement = c.createStatement()) {
                statement.execute("SET LOCAL search_path TO pg_catalog");
                statement.execute("SET LOCAL row_security TO off");
                statement.execute("SET LOCAL lock_timeout TO '2s'");
                statement.execute("SET LOCAL statement_timeout TO " + maximumMillis);
                // Pin physical relations before the first MVCC query, including against non-MVCC-safe TRUNCATE.
                for (TableSchema model : plans.keySet()) {
                    guard.verify();
                    statement.execute("LOCK TABLE ONLY " + table(model) + " IN ACCESS SHARE MODE");
                }
            }
            Checkpoint actual = locked(c, expected.epoch);
            if (!Codec.encode(actual).equals(Codec.encode(expected))) {
                throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
            }
            for (TableSchema model : tables) {
                guard.verify();
                fence.verify();
                if (!"COMPLETE".equals(snapshotCheckpoint(c, model).state)) {
                    throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");
                }
                List<IndexPolicy.Decision> candidates = plans.get(model);
                if (candidates == null) continue;
                String schema = destination(model);
                String relation = table(model);
                verifyUniqueReviewTable(c, model);
                for (IndexPolicy.Decision index : candidates) {
                    guard.verify();
                    if ("DOWNGRADE_UNIQUE".equals(index.action)) {
                        results.add(uniqueConflicts(c, model, index, schema, relation));
                    } else {
                        results.add(new UniqueCheck(model.id, schema, targetName(model), index.sourceName, index.columns,
                                "SPECIAL_INDEX_REQUIRES_PLAN", null, null));
                    }
                }
            }
            guard.verify();
            fence.verify();
            c.rollback();
        }
        return results;
    }

    private List<IndexPolicy.Decision> uniqueReviewPlans(TableSchema table) {
        Set<String> uniqueNames = new HashSet<>();
        for (TableSchema.Index index : table.indexes) {
            if (!index.primary && index.unique) uniqueNames.add(index.name);
        }
        return IndexPolicy.plan(table, settings.product, settings.uniquePolicy).stream()
                .filter(index -> uniqueNames.contains(index.sourceName) && !"CREATE".equals(index.action)).toList();
    }

    private void verifyUniqueReviewTable(Connection c, TableSchema model) throws Exception {
        String relationShape = """
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity
                       AND NOT r.relispartition AND NOT r.relhassubclass
                       AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=r.oid)
                  FROM pg_catalog.pg_class r
                  JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """;
        try (PreparedStatement query = c.prepareStatement(relationShape)) {
            query.setString(1, destination(model));
            query.setString(2, targetName(model));
            try (ResultSet r = query.executeQuery()) {
                if (!r.next() || !r.getBoolean(1)) throw new IllegalStateException("UNIQUE_REVIEW_RELATION_REQUIRES_PLAN");
            }
        }
        validateShape(c, model);
    }

    private UniqueCheck uniqueConflicts(Connection c, TableSchema model, IndexPolicy.Decision index,
                                        String schema, String relation) throws SQLException {
        List<String> columns = index.columns.stream().map(this::q).toList();
        String nonNull = columns.stream().map(column -> column + " IS NOT NULL").collect(Collectors.joining(" AND "));
        String query = "SELECT COUNT(*),COALESCE(SUM(group_rows),0) FROM (SELECT COUNT(*) AS group_rows FROM "
                + relation + " WHERE " + nonNull + " GROUP BY " + String.join(",", columns)
                + " HAVING COUNT(*)>1) AS duplicates";
        try (Statement statement = c.createStatement(); ResultSet result = statement.executeQuery(query)) {
            result.next();
            long groups = result.getLong(1);
            return new UniqueCheck(model.id, schema, targetName(model), index.sourceName, index.columns,
                    groups == 0 ? "NO_DUPLICATES_OBSERVED" : "DUPLICATES_FOUND", groups, result.getLong(2));
        }
    }

    public static final class RepairReceipt {
        public String planId,tableId,planHash,beforeRoot,afterRoot,schemaHash,actor,requestHash,committedAt;
        public Checkpoint checkpoint;
        public long deleted,inserted;
        public boolean alreadyApplied;
    }
    private RepairReceipt receipt(Connection c,RepairPlan plan,RepairPlan.Table table)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT plan_hash,before_root,after_root,schema_hash,epoch,stream_seq,transaction_id,transaction_hash,deleted_rows,inserted_rows,actor,request_hash,committed_at FROM "+metadata("repair")+" WHERE pipeline_id=? AND subscription_id=? AND plan_id=? AND table_id=?")){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);p.setString(3,plan.id);p.setString(4,table.tableId);try(ResultSet r=p.executeQuery()){
                if(!r.next())return null;RepairReceipt receipt=new RepairReceipt();receipt.planId=plan.id;receipt.tableId=table.tableId;receipt.planHash=r.getString(1);receipt.beforeRoot=r.getString(2);receipt.afterRoot=r.getString(3);receipt.schemaHash=r.getString(4);receipt.checkpoint=new Checkpoint();receipt.checkpoint.epoch=r.getLong(5);receipt.checkpoint.sequence=r.getLong(6);receipt.checkpoint.transactionId=r.getString(7);receipt.checkpoint.transactionHash=r.getString(8);receipt.deleted=r.getLong(9);receipt.inserted=r.getLong(10);receipt.actor=r.getString(11);receipt.requestHash=r.getString(12);receipt.committedAt=r.getString(13);receipt.alreadyApplied=true;
                Checkpoint expected=plan.certificate.targetCheckpoints.get(settings.id);
                if(!Objects.equals(receipt.planHash,plan.hash)||!Objects.equals(receipt.beforeRoot,table.beforeRoot)||!Objects.equals(receipt.afterRoot,table.afterRoot)||!Objects.equals(receipt.schemaHash,table.schemaHash)||receipt.deleted!=table.deletes()||receipt.inserted!=table.inserts()||expected==null||!Codec.encode(receipt.checkpoint).equals(Codec.encode(expected)))throw new IllegalStateException("REPAIR_RECEIPT_CONFLICT");return receipt;
            }
        }
    }
    private void repairScope(RepairPlan plan,RepairPlan.Table table){
        repairProduct();plan.validate();
        if(table==null||!settings.id.equals(table.target)||!settings.fingerprint.equals(plan.certificate.fingerprint)||!settings.generation.equals(plan.certificate.generation)||!Objects.equals(Codec.encode(plan.tables.get(settings.id+"/"+table.tableId)),Codec.encode(table)))throw new IllegalArgumentException("REPAIR_SCOPE_INVALID");
    }
    /** Receipt resolution remains valid after resume; it does not assert current live equality. */
    public RepairReceipt repairReceipt(RepairPlan plan,RepairPlan.Table table)throws Exception{
        repairScope(plan,table);
        try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,plan.maximumMillis)){
            c.setAutoCommit(false);locked(c,null);
            if(!repairStorageExists(c)){c.rollback();return null;}
            validateRepairStorage(c);RepairReceipt result=receipt(c,plan,table);guard.verify();c.rollback();return result;
        }
    }
    private static RepairProbe.Result scanRepair(JdbcTargetRead reader,RepairProbe probe)throws Exception{
        while(true){List<TargetRead.Row> rows=reader.next(128);if(rows.isEmpty())break;for(TargetRead.Row row:rows)probe.append(row);}reader.finishScan();return probe.finish();
    }
    /** Caller holds PausedRepairFence and the private validation-report writer lock. */
    public synchronized RepairReceipt repair(RepairPlan plan,RepairPlan.Table selected,ValidationStore store,Path scratch,String actor,String requestHash,PausedRepairFence fence)throws Exception{
        repairScope(plan,selected);RepairPlans.verifyReport(plan,store);
        if(fence==null||actor==null||actor.isEmpty()||actor.length()>128||requestHash==null||!requestHash.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("REPAIR_APPROVAL_INVALID");
        TableSchema table=store.manifest().schemas.get(selected.tableId);Checkpoint expected=plan.certificate.targetCheckpoints.get(settings.id);
        fence.verify();Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,plan.maximumMillis);JdbcTargetRead reader=null;
        try{
            c.setAutoCommit(false);locked(c,null);RepairReceipt prior=receipt(c,plan,selected);if(prior!=null){c.rollback();return prior;}
            reader=new JdbcTargetRead(c,table,settings.product,validationSql(table),plan.maximumRowBytes,plan.maximumMillis,connection->{
                Checkpoint current=locked(connection,expected.epoch);if(!Codec.encode(current).equals(Codec.encode(expected)))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
                if(!"COMPLETE".equals(snapshotCheckpoint(connection,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");RepairDependencies.verify(connection,settings.product,destination(table),targetName(table),table(table));validateShape(connection,table);
            });
            try(RepairProbe probe=new RepairProbe(scratch,table,plan.maximumProbeBytes,Math.max(1,Math.max(selected.beforeRows,selected.afterRows)),plan.maximumRowBytes)){
                RepairProbe.Result before=scanRepair(reader,probe);if(before.rows!=selected.beforeRows||!Objects.equals(before.root,selected.beforeRoot))throw new IllegalStateException("REPAIR_TARGET_DRIFTED");
                long deletes=0,inserts=0;
                // Delete all changed/extra identities first so reviewed business UNIQUE swaps can succeed.
                for(int phase=0;phase<2;phase++){
                    String after="";while(true){List<ValidationStore.Difference> page=store.differences(settings.id,table.id,after,100);if(page.isEmpty())break;
                        for(ValidationStore.Difference difference:page){reader.verify();fence.verify();after=difference.identityHash;ValidationStore.RowPair rows=store.differenceValues(settings.id,table.id,difference.identityHash,Math.min(64L*1024*1024,2L*plan.maximumRowBytes));
                            if(phase==0&&rows.actual!=null){Change deletion=new Change();deletion.operation=Change.Operation.DELETE;deletion.before=rows.actual;deletion.rowId=rows.actualRowId;change(c,table,deletion);deletes++;}
                            if(phase==1&&rows.expected!=null){insert(c,table,rows.expected,rows.expectedRowId);inserts++;}
                        }
                    }
                }
                if(deletes!=selected.deletes()||inserts!=selected.inserts())throw new IllegalStateException("REPAIR_DIFF_COUNTS_CHANGED");
                probe.reset();reader.rescan();RepairProbe.Result after=scanRepair(reader,probe);if(after.rows!=selected.afterRows||!Objects.equals(after.root,selected.afterRoot))throw new IllegalStateException("REPAIR_POSTCHECK_FAILED");
                reader.verify();fence.verify();Checkpoint unchanged=locked(c,expected.epoch);if(!Codec.encode(unchanged).equals(Codec.encode(expected)))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
                String now=java.time.Instant.now().toString();sql(c,"INSERT INTO "+metadata("repair")+" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",settings.pipelineId,settings.id,plan.id,table.id,plan.hash,selected.beforeRoot,selected.afterRoot,selected.schemaHash,expected.epoch,expected.sequence,expected.transactionId,expected.transactionHash,deletes,inserts,actor,requestHash,now);
                c.commit();RepairReceipt result=receipt(c,plan,selected);result.alreadyApplied=false;c.rollback();return result;
            }
        }finally{guard.close();if(reader!=null)reader.close();else c.close();}
    }
    private void verifyPostgresOwnedForeignKeys(Connection c,TableSchema table)throws SQLException{
        String sql="""
                SELECT f.confupdtype,f.confdeltype,nc.nspname,child.relname,np.nspname,parent.relname
                FROM pg_catalog.pg_constraint f
                JOIN pg_catalog.pg_class child ON child.oid=f.conrelid
                JOIN pg_catalog.pg_namespace nc ON nc.oid=child.relnamespace
                JOIN pg_catalog.pg_class parent ON parent.oid=f.confrelid
                JOIN pg_catalog.pg_namespace np ON np.oid=parent.relnamespace
                WHERE f.contype='f' AND (f.conrelid=to_regclass(?) OR f.confrelid=to_regclass(?))
                """;
        try(var query=c.prepareStatement(sql)){
            query.setString(1,table(table));
            query.setString(2,table(table));
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    String child=rows.getString(3),parent=rows.getString(5);
                    if(!Set.of("a","r").contains(rows.getString(1))||!Set.of("a","r").contains(rows.getString(2))
                            ||!routing.namespaces().contains(child)||!routing.namespaces().contains(parent))
                        throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");
                    try{
                        TargetOwnership.verify(c,child,rows.getString(4),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                        TargetOwnership.verify(c,parent,rows.getString(6),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                    }catch(IllegalStateException external){
                        throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED",external);
                    }
                }
            }
        }
    }

    Map<String,String> reviewPostgresTruncate(Connection c,Map<TableSchema,String> snapshots,long sequence,
                                               boolean sourceRestartsIdentity)throws Exception{
        Checkpoint cut=locked(c,null);
        if(cut.sequence!=sequence||cut.skipOperation!=null)throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
        return postgresTruncateCuts(c,snapshots,cut,"SHARE ROW EXCLUSIVE",sourceRestartsIdentity);
    }

    private Map<String,String> postgresTruncateCuts(Connection c,Map<TableSchema,String> snapshots,Checkpoint cut,
                                                    String lockMode,boolean sourceRestartsIdentity)throws Exception{
        if(settings.product!=TargetProduct.POSTGRESQL)
            throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_UNSUPPORTED");
        var ordered=snapshots.keySet().stream().sorted(Comparator.comparing(this::table)).toList();
        for(var table:ordered)lockUniqueTable(c,table,lockMode);
        var oids=new TreeMap<String,String>();
        for(var table:ordered){
            if(!includes(table)||table.primaryKey.isEmpty())throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_UNSUPPORTED");
            var snapshot=snapshotCheckpoint(c,table);
            if(!"COMPLETE".equals(snapshot.state)||!Objects.equals(snapshots.get(table),snapshot.snapshotId))
                throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
            validateShape(c,table,null,settings.postgresExistingForeignKeys);
            if(settings.postgresExistingForeignKeys)verifyPostgresOwnedForeignKeys(c,table);
            oids.put(table.id,RepairDependencies.verifyPostgresRelation(c,destination(table),targetName(table)));
        }
        var allowed=new HashSet<>(oids.values());
        var cuts=new TreeMap<String,String>();
        for(var table:ordered){
            String oid=oids.get(table.id);
            if(sourceRestartsIdentity)checkPostgresTruncateSequenceOwnership(c,oid);
            var foreignKeys=RepairDependencies.postgresTruncateForeignKeys(c,oid,allowed);
            String query="SELECT pg_relation_filenode(r.oid)::text,d.oid::text"
                    +" FROM pg_class r CROSS JOIN pg_database d"
                    +" WHERE d.datname=current_database() AND r.oid=?::oid AND r.relkind='r' AND r.relpersistence='p'";
            try(var statement=c.prepareStatement(query)){
                statement.setString(1,oid);
                try(var rows=statement.executeQuery()){
                    if(!rows.next()||rows.getString(1)==null)
                        throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
                    var proof=new ArrayList<Object>(Arrays.asList(oid,rows.getString(1),rows.getString(2),
                            snapshots.get(table),cut.sequence,cut.transactionId,cut.transactionHash));
                    if(!foreignKeys.isEmpty())proof.add(foreignKeys);
                    cuts.put(table.id,Codec.sha256(Codec.encode(proof)));
                }
            }
        }
        return cuts;
    }

    private static void checkPostgresTruncateSequenceOwnership(Connection c,String tableOid)throws SQLException{
        String sql="""
                SELECT 1 FROM pg_catalog.pg_depend d
                JOIN pg_catalog.pg_class sequence ON sequence.oid=d.objid AND sequence.relkind='S'
                WHERE d.classid='pg_class'::regclass AND d.refclassid='pg_class'::regclass
                  AND d.refobjid=?::oid AND d.refobjsubid>0 AND d.deptype IN ('a','i')
                LIMIT 1
                """;
        try(var query=c.prepareStatement(sql)){
            query.setString(1,tableOid);
            try(var rows=query.executeQuery()){
                if(rows.next())throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_OWNED_SEQUENCE_REQUIRES_PLAN");
            }
        }
    }

    private void applyPostgresTruncate(Connection c,Checkpoint cut,List<Change> frame)throws Exception{
        var snapshots=new LinkedHashMap<TableSchema,String>();
        String sourceIdentity=frame.getFirst().attributes.get(PostgresTruncateRecovery.SOURCE_RESTART_IDENTITY);
        if(sourceIdentity!=null&&!"true".equals(sourceIdentity))
            throw new IllegalStateException("POSTGRESQL_TRUNCATE_APPROVAL_INVALID");
        for(var marker:frame){
            if(!Objects.equals(sourceIdentity,marker.attributes.get(PostgresTruncateRecovery.SOURCE_RESTART_IDENTITY)))
                throw new IllegalStateException("POSTGRESQL_TRUNCATE_APPROVAL_INVALID");
            if(!PostgresRelationEvidence.hash(marker.attributes.get("target."+settings.id)))
                throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_UNSUPPORTED");
            TableSchema table=preparedTable(marker);
            if(snapshots.containsKey(table))throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
            snapshots.put(table,marker.attributes.get("snapshotId"));
        }
        JdbcMysqlSchemaMigration.ddlSession(c,false);
        var cuts=postgresTruncateCuts(c,snapshots,cut,"ACCESS EXCLUSIVE","true".equals(sourceIdentity));
        for(var marker:frame){
            if(!cuts.get(marker.tableId).equals(marker.attributes.get("target."+settings.id)))
                throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
        }
        PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,"POSTGRESQL_TRUNCATE");
        String tables=snapshots.keySet().stream().map(table->"ONLY "+table(table)).collect(Collectors.joining(", "));
        try(Statement statement=c.createStatement()){
            statement.execute("TRUNCATE TABLE "+tables+" CONTINUE IDENTITY RESTRICT");
        }
    }

    private TableSchema preparedTable(Change change){
        TableSchema table=schemas.get(change.tableId);
        if(table==null||table.version!=change.schemaVersion)throw new IllegalStateException("SINK_SCHEMA_NOT_PREPARED");
        return table;
    }

    private void change(Connection c,TableSchema table,Change change)throws Exception{
        var operation=change.operation;
        var bucket=routing.bucket(table);
        if(bucket!=null){
            boolean before=bucket.includes(table,change.before);
            boolean after=bucket.includes(table,change.after);
            if(!before&&!after)return;
            if(operation==Change.Operation.UPDATE&&before!=after)
                operation=after?Change.Operation.INSERT:Change.Operation.DELETE;
        }
        if(operation==Change.Operation.INSERT||operation==Change.Operation.SNAPSHOT){insert(c,table,change.after,change.rowId);return;}
        if(operation!=Change.Operation.UPDATE&&operation!=Change.Operation.DELETE)throw new IllegalStateException("DDL_PLAN_REQUIRED");
        boolean gaussPrimaryKeyImage = settings.product == TargetProduct.POSTGRESQL && "GAUSSDB".equals(table.sourceEngine)
                && !table.primaryKey.isEmpty() && "true".equals(table.properties.get(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY));
        if (gaussPrimaryKeyImage) {
            if (change.before == null || change.before.size() != table.columns.size())
                throw new IllegalArgumentException("ROW_WIDTH_INVALID");
            for (String key : table.primaryKey)
                if (!change.before.get(table.column(key)).present) throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");
        } else image(table, change.before);
        boolean update=operation==Change.Operation.UPDATE;if(update)image(table,change.after);
        String where=keys(table).stream().map(k->q(k)+"=?").collect(Collectors.joining(" AND "));
        String query=update?"UPDATE "+table(table)+" SET "+table.columns.stream().map(col->q(col.name)+"=?").collect(Collectors.joining(","))+" WHERE "+where:"DELETE FROM "+table(table)+" WHERE "+where;
        try(PreparedStatement p=c.prepareStatement(query)){
            int n=1;if(update)for(int i=0;i<table.columns.size();i++)bind(p,n++,table.columns.get(i),change.after.get(i));
            if(table.keyless()){requireRowId(change.rowId);p.setString(n,change.rowId);}else for(String key:keys(table)){int i=table.column(key);Cell cell=change.before.get(i);if(cell.value==null)throw new IllegalArgumentException("IDENTITY_IS_NULL");bind(p,n++,table.columns.get(i),cell);}
            if(p.executeUpdate()!=1)throw new IllegalStateException("TARGET_ROW_MISSING_OR_AMBIGUOUS");
        }
    }
    @Override public synchronized void apply(long epoch,long sequence,SourceTransaction tx)throws Exception{
        tx.validate();if(!settings.generation.equals(tx.streamGeneration))throw new IllegalStateException("STREAM_GENERATION_MISMATCH");String hash=Codec.sha256(Codec.encode(tx));
        try(Connection c=connect()){
            inTransaction(c,()->{
                Checkpoint cp=locked(c,epoch);
                if(sequence==cp.sequence&&tx.id.equals(cp.transactionId)&&hash.equals(cp.transactionHash)){if(cp.skipOperation!=null)throw new IllegalStateException("SINK_TRANSACTION_WAS_SKIPPED");return null;}
                if(sequence!=Math.addExact(cp.sequence,1))throw new IllegalStateException("SINK_SEQUENCE_GAP_OR_REPLAY_CHANGED");
                Set<String> checked=new HashSet<>();
                for(int index=0;index<tx.changes.size();){
                    Change change=tx.changes.get(index++);
                    if(change.operation==Change.Operation.BARRIER)continue;
                    if(change.operation==Change.Operation.TRUNCATE){
                        int start=index-1;
                        String approval=change.attributes.get(PostgresTruncateRecovery.PROOF);
                        while(index<tx.changes.size()){
                            Change next=tx.changes.get(index);
                            if(next.operation!=Change.Operation.TRUNCATE||!approval.equals(next.attributes.get(PostgresTruncateRecovery.PROOF)))break;
                            index++;
                        }
                        applyPostgresTruncate(c,cp,tx.changes.subList(start,index));
                        continue;
                    }
                    TableSchema table=preparedTable(change);
                    if(checked.add(table.id)){
                        TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                        if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");
                    }
                    change(c,table,change);
                }
                sql(c,"UPDATE "+metadata("job")+" SET stream_seq=?,transaction_id=?,transaction_hash=?"+(skipAware?","+q("skip_operation")+"=NULL,"+q("skip_hash")+"=NULL":"")+" WHERE pipeline_id=? AND subscription_id=?",sequence,tx.id,hash,settings.pipelineId,settings.id);
                return null;
            });
        }
    }
    private SnapshotCheckpoint snapshotCheckpoint(Connection c,TableSchema table)throws Exception{
        return snapshotCheckpoint(c,table,true);
    }
    private SnapshotCheckpoint snapshotCheckpoint(Connection c,TableSchema table,boolean lock)throws Exception{
        var layout=routing.shards(table);
        if(layout!=null)new PostgresHashShards(settings).verify(c,table.id,route(table),layout);
        TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
        if(!registered(c,table))throw new IllegalStateException("SINK_SCHEMA_NOT_PREPARED");
        String metadataTable=metadata("table");
        try(PreparedStatement p=c.prepareStatement("SELECT snapshot_id,snapshot_state,next_part,row_count FROM "+(lock?lockedTable(metadataTable):metadataTable)+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?"+(lock?forUpdate():""))){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);p.setString(3,table.id);try(ResultSet rs=p.executeQuery()){rs.next();SnapshotCheckpoint cp=new SnapshotCheckpoint();cp.snapshotId=rs.getString(1);cp.state=rs.getString(2);cp.nextPart=rs.getInt(3);cp.rows=rs.getLong(4);return cp;}
        }
    }
    /** Compare the original source snapshot under target write locks. Commit ownership and all baseline receipts together. */
    synchronized void verifyExistingBaseline(Journal journal,Journal.Lease lease,Collection<TableSchema> sourceTables,
            Map<String,Journal.SnapshotState> snapshots,SnapshotDispatcher.Health health)throws Exception{
        if((settings.product!=TargetProduct.POSTGRESQL&&settings.product!=TargetProduct.MYSQL
                &&settings.product!=TargetProduct.KINGBASE&&!oracle()&&!dm()&&!sqlServer()&&!usesGaussCatalog()&&!oceanBase()&&!gbase8s())||settings.postgresExistingForeignKeys
                ||settings.uniquePolicy!=UniquePolicy.DOWNGRADE_BUSINESS)
            throw new IllegalArgumentException("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE");
        var selected=sourceTables.stream().filter(this::includes).sorted(Comparator.comparing(this::table)).toList();
        if(selected.isEmpty())throw new IllegalStateException("TARGET_BASELINE_TABLE_REQUIRED");
        try(Connection c=connect(); RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){
            var precreatedOwnershipSchemas=new TreeSet<String>();
            if(gbase8s()){
                if(gbase8sLayout!=Gbase8sProfile.ReceiptLayout.CURRENT)
                    throw new IllegalStateException("GBASE8S_TARGET_MIGRATION_REQUIRED");
                requireCurrentOwnership(c,settings.metadataSchema);
                TargetOwnership.initialize(c,settings.metadataSchema,true,ownershipTable());
            }
            if(oracle()||dm()){
                if(oracle())OracleExistingBaseline.requireServer(c);
                else DmExistingBaseline.requireServer(c);
                for(TableSchema table:selected){
                    health.check();guard.verify();
                    if(!exists(c,table))throw new IllegalStateException("TARGET_BASELINE_TABLE_MISSING");
                    if(dm())DmStorage.plan(table,settings.acknowledgeTextConversions);
                    precreatedOwnershipSchemas.add(destination(table));
                }
                for(String schema:precreatedOwnershipSchemas){
                    requireCurrentOwnership(c,schema);
                    // Create empty registries before a native DDL statement could commit the baseline transaction.
                    TargetOwnership.initialize(c,schema,true,ownershipTable());
                }
            }
            if(mysql()){
                boundRecoveryLocks(c);
                if(oceanBase())requireOceanBaseBaseline(c);
                else MysqlExistingBaseline.requireServer(c);
                for(TableSchema table:selected){
                    health.check();guard.verify();
                    if(!exists(c,table))throw new IllegalStateException("TARGET_BASELINE_TABLE_MISSING");
                    requireCurrentOwnership(c,destination(table));
                    if(!OceanBaseProfile.tableExists(c,destination(table),ownershipTable()))
                        TargetOwnership.initialize(c,destination(table),false,ownershipTable());
                }
                if(!oceanBase())c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            }
            try (var oceanBaseLocks = oceanBase()
                    ? OceanBaseExistingBaseline.lock(c,selected.stream().map(this::table).toList()) : null) {
                inTransaction(c,()->{
                    if(oceanBaseLocks!=null){
                        oceanBaseLocks.verify();
                        OceanBaseExistingBaseline.requireDependencies(c,settings.metadataSchema,metadataName("job"));
                        OceanBaseExistingBaseline.requireDependencies(c,settings.metadataSchema,metadataName("table"));
                    }else if(sqlServer()){
                        try(Statement session=c.createStatement()){session.execute("SET LOCK_TIMEOUT 5000");}
                        SqlServerSinkProfile.requireBaselineVisibility(c);
                    }else if(oracle()){
                        OracleExistingBaseline.requirePlainTable(c,settings.metadataSchema,metadataName("job"));
                        OracleExistingBaseline.requirePlainTable(c,settings.metadataSchema,metadataName("table"));
                        for(String schema:precreatedOwnershipSchemas)
                            OracleExistingBaseline.requirePlainTable(c,schema,ownershipTable());
                    }else if(dm()){
                        DmExistingBaseline.lockTable(c,metadata("job"));
                        DmExistingBaseline.lockTable(c,metadata("table"));
                        DmExistingBaseline.requirePlainTable(c,settings.metadataSchema,metadataName("job"),false);
                        DmExistingBaseline.requirePlainTable(c,settings.metadataSchema,metadataName("table"),false);
                        for(String schema:precreatedOwnershipSchemas){
                            DmExistingBaseline.lockTable(c,q(schema)+"."+q(ownershipTable()));
                            DmExistingBaseline.requirePlainTable(c,schema,ownershipTable(),false);
                        }
                    }else if(gbase8s()){
                        Gbase8sExistingBaseline.lockPlainTable(c,metadataName("job"),metadata("job"));
                        Gbase8sExistingBaseline.lockPlainTable(c,metadataName("table"),metadata("table"));
                        Gbase8sExistingBaseline.lockPlainTable(c,ownershipTable(),q(settings.metadataSchema)+"."+q(ownershipTable()));
                        requireCurrentOwnership(c,settings.metadataSchema);
                    }else if(!mysql()){
                        try(Statement session=c.createStatement()){
                            session.execute("SET LOCAL statement_timeout = '10min'");
                            if(openGauss)session.execute("SET LOCAL lockwait_timeout = '20s'");
                            else if(!usesGaussCatalog()){
                                session.execute("SET LOCAL lock_timeout = '20s'");
                                session.execute("SET LOCAL row_security = off");
                            }
                        }
                    }
                    Checkpoint checkpoint=locked(c,lease.epoch);
                    int known=0;
                    for(TableSchema table:selected){
                        health.check();guard.verify();
                        if(table.primaryKey.isEmpty())throw new IllegalStateException("TARGET_BASELINE_PRIMARY_KEY_REQUIRED");
                        if(!exists(c,table))throw new IllegalStateException("TARGET_BASELINE_TABLE_MISSING");
                        if(sqlServer()){
                            SqlServerSinkProfile.lockBaselineTable(c,table(table));
                            SqlServerSinkProfile.requirePlainBaselineTable(c,destination(table),targetName(table));
                            validateShape(c,table);
                        }else if(oracle()){
                            OracleExistingBaseline.lockTable(c,table(table));
                            OracleExistingBaseline.requirePlainTable(c,destination(table),targetName(table));
                            validateShape(c,table);
                        }else if(dm()){
                            DmExistingBaseline.lockTable(c,table(table));
                            DmExistingBaseline.requirePlainTable(c,destination(table),targetName(table),true);
                            validateShape(c,table);
                        }else if(oceanBase()){
                            OceanBaseExistingBaseline.requirePlainBusinessTable(c,destination(table),targetName(table));
                            validateShape(c,table);
                        }else if(gbase8s()){
                            Gbase8sExistingBaseline.lockPlainTable(c,targetName(table),table(table));
                            Gbase8sProfile.validate(table,settings.uniquePolicy);
                            validateShape(c,table);
                        }else if(mysql()){
                            validateShape(c,table);
                            RepairDependencies.verify(c,settings.product,destination(table),targetName(table),table(table));
                            MysqlExistingBaseline.requirePlainTable(c,destination(table),targetName(table));
                        }else{
                            // GBase 8c restricts lockwait_timeout to a superuser. Use a nonblocking business-table lock.
                            RepairDependencies.lockAndVerifyPostgres(c,destination(table),targetName(table),table(table),
                                    usesGaussCatalog(),settings.product==TargetProduct.GBASE_8C);
                            validateShape(c,table);
                            requirePlainBaselineTable(c,table);
                        }
                        if(registered(c,table)){
                            known++;
                            Journal.SnapshotState expected=SnapshotDispatcher.snapshot(snapshots,table);
                            SnapshotCheckpoint receipt=snapshotCheckpoint(c,table);
                            if(!"COMPLETE".equals(receipt.state)||!expected.snapshotId.equals(receipt.snapshotId)
                                    ||expected.nextPart!=receipt.nextPart||expected.rows!=receipt.rows)
                                throw new IllegalStateException("TARGET_BASELINE_RECEIPT_CHANGED");
                            TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,
                                    settings.generation,ownershipTable());
                        }
                    }
                    if(known!=selected.size()){
                        if(known!=0||checkpoint.sequence!=0||checkpoint.transactionId!=null||checkpoint.transactionHash!=null
                                ||checkpoint.skipOperation!=null)
                            throw new IllegalStateException("TARGET_BASELINE_RECEIPT_CHANGED");
                        for(TableSchema table:selected){
                            Journal.SnapshotState snapshot=SnapshotDispatcher.snapshot(snapshots,table);
                            if(!"COMPLETE".equals(snapshot.state)||snapshot.baseline==null||table.version!=snapshot.schemaVersion)
                                throw new IllegalStateException("TARGET_BASELINE_MANIFEST_INVALID");
                            String lastPartHash=compareBaseline(c,journal,table,snapshot,health,guard);
                            requireCurrentOwnership(c,destination(table));
                            if(oceanBase())OceanBaseExistingBaseline.requireDependencies(c,destination(table),ownershipTable());
                            else if(mysql())RepairDependencies.verify(c,settings.product,destination(table),ownershipTable(),
                                    q(destination(table))+"."+q(ownershipTable()));
                            else if(!oracle()&&!dm()&&!gbase8s())TargetOwnership.initialize(c,destination(table),false,ownershipTable());
                            TargetOwnership.claim(c,destination(table),targetName(table),settings.pipelineId,settings.id,
                                    settings.generation,ownershipTable());
                            sql(c,"INSERT INTO "+metadata("table")+" (pipeline_id,subscription_id,table_id,schema_version,"
                                            +"schema_hash,snapshot_id,snapshot_state,next_part,row_count,last_part_hash) VALUES (?,?,?,?,?,?,'COMPLETE',?,?,?)",
                                    settings.pipelineId,settings.id,table.id,table.version,Codec.sha256(Codec.encode(table)),
                                    snapshot.snapshotId,snapshot.nextPart,snapshot.rows,lastPartHash);
                        }
                    }
                    health.check();guard.verify();
                    if(oceanBaseLocks!=null)oceanBaseLocks.verify();
                    return null;
                });
            }
        }
        for(TableSchema table:selected)schemas.put(table.id,Codec.decode(Codec.encode(table),TableSchema.class));
    }

    private void requirePlainBaselineTable(Connection c,TableSchema table)throws SQLException {
        String plainTable=usesGaussCatalog()?"""
                r.parttype='n' AND COALESCE('orientation=row'=ANY(r.reloptions),true)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef d WHERE d.adrelid=r.oid)
                """:"""
                NOT r.relispartition
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=r.oid AND a.attnum>0
                        AND NOT a.attisdropped AND (a.attgenerated<>'' OR a.attidentity<>''))
                """;
        try(var query=c.prepareStatement("""
                SELECT r.relpersistence='p' AND %s
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid=r.oid AND k.contype NOT IN ('p','n'))
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid=r.oid AND i.indisunique AND NOT i.indisprimary)
                FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                WHERE n.nspname=? AND r.relname=?
                """.formatted(plainTable))){
            query.setString(1,destination(table));query.setString(2,targetName(table));
            try(var row=query.executeQuery()){
                if(!row.next()||!row.getBoolean(1))throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
    }

    private String compareBaseline(Connection c,Journal journal,TableSchema table,Journal.SnapshotState snapshot,
            SnapshotDispatcher.Health health,RepairConnectionGuard guard)throws Exception{
        long targetRows=settings.product==TargetProduct.MYSQL?MysqlExistingBaseline.lockAndCount(c,table(table),q(table.primaryKey.getFirst()),guard)
                :countBaseline(c,table);
        if(targetRows!=snapshot.rows)throw new IllegalStateException("TARGET_BASELINE_ROW_COUNT_MISMATCH");
        String lastPartHash=null;
        long sourceRows=0;
        for(int part=0;part<snapshot.nextPart;part++){
            health.check();guard.verify();
            Journal.SnapshotPart chunk;
            try{chunk=journal.snapshotParts(snapshot.scope,table.id,snapshot.snapshotId,part,1).getFirst();}
            catch(JdbcJournal.Fenced|InterruptedException failure){throw failure;}
            catch(Exception failure){throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_STORAGE,failure);}
            sourceRows=Math.addExact(sourceRows,chunk.rows.size());
            int batch=sqlServer()?Math.min(128,2000/table.primaryKey.size()):128;
            for(int first=0;first<chunk.rows.size();first+=batch){
                guard.verify();
                verifyBaselineRows(c,table,chunk.rows.subList(first,Math.min(first+batch,chunk.rows.size())),guard);
            }
            if(part==snapshot.nextPart-1)lastPartHash=Codec.sha256(Codec.encode(chunk.rows));
        }
        if(sourceRows!=snapshot.rows)throw new IllegalStateException("TARGET_BASELINE_MANIFEST_INVALID");
        return lastPartHash;
    }

    private long countBaseline(Connection c,TableSchema table)throws SQLException{
        String aggregate=sqlServer()?"COUNT_BIG(*)":"COUNT(*)";
        try(var query=c.createStatement();var count=query.executeQuery("SELECT "+aggregate+" FROM "+table(table))){
            if(!count.next())throw new IllegalStateException("TARGET_BASELINE_ROW_COUNT_MISMATCH");
            return count.getLong(1);
        }
    }

    private void verifyBaselineRows(Connection c,TableSchema table,List<List<Cell>> source,RepairConnectionGuard guard)throws Exception{
        List<Integer> keys=table.primaryKey.stream().map(table::column).toList();
        String predicate;
        if(sqlServer()){
            // SQL Server has no tuple IN predicate. A single row uses all of its ordered key columns.
            String key=table.primaryKey.stream().map(name->q(name)+"=?").collect(Collectors.joining(" AND "));
            predicate=String.join(" OR ",Collections.nCopies(source.size(),"("+key+")"));
        }else{
            String names="("+table.primaryKey.stream().map(this::q).collect(Collectors.joining(","))+")";
            String parameters="("+String.join(",",Collections.nCopies(keys.size(),"?"))+")";
            predicate=names+" IN ("+String.join(",",Collections.nCopies(source.size(),parameters))+")";
        }
        Map<String,String> remaining=new HashMap<>();
        try(var query=c.prepareStatement(validationSql(table)+" WHERE "+predicate+(settings.product==TargetProduct.MYSQL?" FOR UPDATE":""))){
            query.setFetchSize(8);
            int parameter=1;
            for(List<Cell> row:source){
                if(remaining.put(RowValues.identity(table,row,null),Codec.sha256(RowValues.canonical(table,row)))!=null)
                    throw new IllegalStateException("TARGET_BASELINE_SOURCE_IDENTITY_DUPLICATE");
                for(int key:keys)bind(query,parameter++,table.columns.get(key),row.get(key));
            }
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    List<Cell> actual=JdbcTargetRead.readRow(rows,table,settings.product,4*1024*1024,guard::verify).values;
                    String expected=remaining.remove(RowValues.identity(table,actual,null));
                    if(expected==null||!expected.equals(Codec.sha256(RowValues.canonical(table,actual))))
                        throw new IllegalStateException("TARGET_BASELINE_ROW_MISMATCH");
                }
            }
        }
        if(!remaining.isEmpty())throw new IllegalStateException("TARGET_BASELINE_ROW_MISMATCH");
    }

    @Override public synchronized SnapshotCheckpoint beginSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{
        if(!"COMPLETE".equals(snapshot.state)||!table.id.equals(snapshot.tableId)||snapshot.schemaVersion>table.version
                ||table.keyless()&&snapshot.schemaVersion!=table.version)throw new IllegalArgumentException("SNAPSHOT_NOT_COMPLETE");
        try(Connection c=connect()){
            return inTransaction(c,()->{
                locked(c,epoch);SnapshotCheckpoint cp=snapshotCheckpoint(c,table);
                if(snapshot.schemaVersion!=table.version&&(!"COMPLETE".equals(cp.state)
                        ||!snapshot.snapshotId.equals(cp.snapshotId)||snapshot.nextPart!=cp.nextPart||snapshot.rows!=cp.rows))
                    throw new IllegalStateException("SNAPSHOT_SCHEMA_MIGRATION_REQUIRED");
                if(cp.snapshotId==null){try(Statement st=c.createStatement();ResultSet rs=st.executeQuery(probeAnyRow(table))){if(rs.next())throw new IllegalStateException("SNAPSHOT_TARGET_NOT_EMPTY");}
                    sql(c,"UPDATE "+metadata("table")+" SET snapshot_id=?,snapshot_state='BUILDING' WHERE pipeline_id=? AND subscription_id=? AND table_id=?",snapshot.snapshotId,settings.pipelineId,settings.id,table.id);cp.snapshotId=snapshot.snapshotId;cp.state="BUILDING";
                }else if(!snapshot.snapshotId.equals(cp.snapshotId))throw new IllegalStateException("SNAPSHOT_REBASE_REQUIRES_PLAN");
                return cp;
            });
        }
    }
    @Override public synchronized void snapshotPart(long epoch,TableSchema table,String snapshotId,Journal.SnapshotPart part)throws Exception{
        if(part.part<0||part.rows==null||part.rows.isEmpty())throw new IllegalArgumentException("SNAPSHOT_PART_INVALID");String hash=Codec.sha256(Codec.encode(part.rows));
        try(Connection c=connect()){
            inTransaction(c,()->{
                locked(c,epoch);SnapshotCheckpoint cp=snapshotCheckpoint(c,table);
                if(!snapshotId.equals(cp.snapshotId))throw new IllegalStateException("SNAPSHOT_SESSION_CHANGED");
                if(part.part==cp.nextPart-1){
                    try(PreparedStatement p=c.prepareStatement("SELECT last_part_hash FROM "+metadata("table")+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){p.setString(1,settings.pipelineId);p.setString(2,settings.id);p.setString(3,table.id);try(ResultSet rs=p.executeQuery()){rs.next();if(!hash.equals(rs.getString(1)))throw new IllegalStateException("SNAPSHOT_PART_CONTENT_CHANGED");}}
                    return null;
                }
                if(part.part!=cp.nextPart||!"BUILDING".equals(cp.state))throw new IllegalStateException("SNAPSHOT_PART_GAP");
                var bucket=routing.bucket(table);
                int ordinal=0;
                for(List<Cell> row:part.rows){
                    if(bucket==null||bucket.includes(table,row))
                        insert(c,table,row,Codec.sha256(snapshotId+":"+part.part+":"+ordinal));
                    ordinal++;
                }
                sql(c,"UPDATE "+metadata("table")+" SET next_part=?,row_count=?,last_part_hash=? WHERE pipeline_id=? AND subscription_id=? AND table_id=?",Math.addExact(cp.nextPart,1),Math.addExact(cp.rows,part.rows.size()),hash,settings.pipelineId,settings.id,table.id);
                return null;
            });
        }
    }
    @Override public synchronized void finishSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{
        try(Connection c=connect()){
            inTransaction(c,()->{
                locked(c,epoch);SnapshotCheckpoint cp=snapshotCheckpoint(c,table);
                if(!"COMPLETE".equals(snapshot.state)||!snapshot.snapshotId.equals(cp.snapshotId)||cp.nextPart!=snapshot.nextPart||cp.rows!=snapshot.rows)throw new IllegalStateException("SNAPSHOT_MANIFEST_MISMATCH");
                sql(c,"UPDATE "+metadata("table")+" SET snapshot_state='COMPLETE' WHERE pipeline_id=? AND subscription_id=? AND table_id=?",settings.pipelineId,settings.id,table.id);
                return null;
            });
        }
    }
    @Override public Map<String,Object> diagnostics()throws Exception{Map<String,Object> result=new LinkedHashMap<>();result.put("id",id());result.put("consistency",consistency().name());result.put("product",settings.product.name());result.put("checkpoint",checkpoint());result.put("uniquePolicy",settings.uniquePolicy.name());return result;}
    @Override public void close()throws SQLException{if(anchor!=null){anchor.close();anchor=null;}}
}
