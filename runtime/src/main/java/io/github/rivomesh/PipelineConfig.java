package io.github.rivomesh;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.transport.ibmmq.IbmMqAddress;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** The first-release pipeline task format. */
public final class PipelineConfig {
    public static final int FORMAT_VERSION = 1;
    // Physical state identity has an independent version from the task file.
    private static final int PHYSICAL_IDENTITY_VERSION = 3;
    public int formatVersion=FORMAT_VERSION;
    public String pipelineId,nodeId="rivomesh-node";
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String mysqlStartGtidSet;
    public Config.Source source=new Config.Source();
    public List<String> databases=new ArrayList<>();
    public Map<String,List<String>> sourceTables=new TreeMap<>();
    public List<Target> targets=new ArrayList<>();
    /** Provenance of the connection revisions materialized by the controller at task creation. */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public com.fasterxml.jackson.databind.node.ObjectNode connectionBindings;

    public enum GaussDdlPolicy { AUTO, REVIEW }

    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public GaussDdlPolicy gaussDdlPolicy;

    public boolean automaticGaussDdl() {
        return gaussDdlPolicy != GaussDdlPolicy.REVIEW;
    }

    public Storage journal=new Storage();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
    public boolean kafkaHistoryFromFirstSend;
    public int chunkSize=1000,maxTransactionRows=100000;
    public long leaseMillis=30000,heartbeatMillis=5000,pollIntervalMillis=200,retryDelayMillis=2000;
    private Path base=Paths.get(".").toAbsolutePath();
    private boolean implicitExternalJournalNamespace;
    public static final class Storage {
        public String mode="LOCAL",path="data/journal",namespace=JdbcJournal.DEFAULT_NAMESPACE,url,username,password;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String writerAssignment;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean managedWriter;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean splitStoreHandoff;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean replicateLocalJournal;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean automaticFailover;
        public TargetProduct product=TargetProduct.POSTGRESQL;
        public long maxBytes=1024L*1024*1024;
    }
    public enum SyncMode { SNAPSHOT_AND_INCREMENTAL, SNAPSHOT_ONLY, INCREMENTAL_ONLY }
    public enum BusinessStructurePolicy { CREATE_IF_MISSING, USE_EXISTING }

    public static final class Qdrant {
        public int dimensions;
    }

    public static final class Target {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Qdrant qdrant;
        public String id,url,username,password,metadataSchema=JdbcSink.DEFAULT_METADATA_NAMESPACE;
        @com.fasterxml.jackson.annotation.JsonIgnore
        public TargetProduct product;
        private String providerProduct;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public JsonNode connectorOptions;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String connectorKind;

        public StatefulTargetProvider.Settings statefulSettings(String generation, String fingerprint) {
            return new StatefulTargetProvider.Settings(new StatefulTargetProvider.Login(url, username, password),
                    id, generation, fingerprint, metadataSchema, mappings == null ? Map.of() : mappings);
        }

        @com.fasterxml.jackson.annotation.JsonGetter("product")
        public String productId() { return providerProduct != null ? providerProduct : product == null ? null : product.name(); }

        @com.fasterxml.jackson.annotation.JsonSetter("product")
        public void setProductId(String value) {
            providerProduct = null;
            product = null;
            if (value == null) return;
            if (!MessageConnectors.productId(value) || "PROVIDED_MESSAGE".equals(value) || "PROVIDED_FILE".equals(value))
                throw new IllegalArgumentException("TARGET_PRODUCT_INVALID");
            try { product = TargetProduct.fromName(value); }
            catch (IllegalArgumentException unknown) {
                providerProduct = value;
                var jdbc = JdbcTargets.find(value);
                var analytical = AnalyticalTargets.find(value);
                product = jdbc != null ? jdbc.engine() : analytical != null ? analytical.engine()
                        : SnapshotFiles.find(value) != null ? TargetProduct.PROVIDED_FILE : TargetProduct.PROVIDED_MESSAGE;
            }
        }

        public Map<String,String> normalizedConnectorOptions(MessageConnectors.Entry entry) {
            return MessageConnectors.options(entry, optionFields("MESSAGE_CONNECTOR"));
        }

        private Map<String,String> optionFields(String prefix) {
            var supplied = new TreeMap<String,String>();
            if (connectorOptions != null) {
                if (!connectorOptions.isObject() || connectorOptions.size() > 32)
                    throw new IllegalArgumentException(prefix + "_OPTION_INVALID");
                var fields = connectorOptions.fields();
                while (fields.hasNext()) {
                    var field = fields.next();
                    if (!field.getValue().isTextual()) throw new IllegalArgumentException(prefix + "_OPTION_INVALID");
                    supplied.put(field.getKey(), field.getValue().textValue());
                }
            }
            return supplied;
        }

        public boolean providedFile() { return product == TargetProduct.PROVIDED_FILE; }

        public SnapshotFileProvider.SinkSettings fileSettings(String fingerprint) {
            return new SnapshotFileProvider.SinkSettings(url, id, fingerprint, mappings == null ? Map.of() : mappings);
        }

        public boolean providedJdbc() { return providerProduct != null && JdbcTargets.external(providerProduct); }
        public boolean providedAnalytical() { return providerProduct != null && AnalyticalTargets.external(providerProduct); }

        public Map<String,String> analyticalOptions(AnalyticalTargets.Entry entry) {
            return MessageConnectors.options(entry.profile().options(), optionFields("ANALYTICAL_TARGET"), "ANALYTICAL_TARGET");
        }

        public JdbcTargets.Policy jdbcPolicy() {
            if (product != TargetProduct.POSTGRESQL) return null;
            var entry = JdbcTargets.require(productId());
            if (!providedJdbc()) return new JdbcTargets.Policy(entry, Map.of());
            return new JdbcTargets.Policy(entry, MessageConnectors.options(entry.profile().options(),
                    optionFields("JDBC_TARGET"), "JDBC_TARGET"));
        }

        public ConnectorProvider.Settings providedMessageSettings(MessageConnectors.Entry entry) {
            return new ConnectorProvider.Settings(url,username,password,null,List.of(),
                    Set.copyOf(mappings.values()),normalizedConnectorOptions(entry),
                    messaging.connectTimeoutMillis,messaging.requestTimeoutMillis,messaging.autoCreate);
        }
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public SyncMode syncMode;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public BusinessStructurePolicy businessStructurePolicy;
        public boolean reuseBusinessStructure() { return businessStructurePolicy == BusinessStructurePolicy.USE_EXISTING; }
        public SyncMode effectiveSyncMode() {
            return syncMode == null ? SyncMode.SNAPSHOT_AND_INCREMENTAL : syncMode;
        }
        public boolean usesPublicationStart() {
            return effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                    && product != null && (product.messaging()
                    || product == TargetProduct.CLICKHOUSE && (clickhouse == null || clickhouse.backupBaseline == null));
        }
        public boolean fixedKafkaAppend() {
            return product == TargetProduct.KAFKA && messaging != null && messaging.physicalTopic != null
                    && messaging.kafkaAppend && effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY && !messaging.autoCreate
                    && messaging.recoveryNotice == null && !messaging.retainPublicationAttempts && !messaging.gapNotice;
        }
        public JdbcSink.UniquePolicy uniquePolicy=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean postgresExistingForeignKeys;
        public Map<String,String> mappings=new TreeMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
        public List<TableRouting.Rule> tableRoutes=new ArrayList<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean explicitTablesOnly;
        public TableRouting routing(){return new TableRouting(mappings,tableRoutes,explicitTablesOnly,product,metadataSchema);}
        public boolean includes(TableSchema table){return explicitTablesOnly?routing().includes(table):mappings.containsKey(table.database);}
        public Messaging messaging;
        public ClickHouse clickhouse;
        public Doris doris;
        public Hive hive;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Gbase8a gbase8a;
        public Dm dm;
    }
    public static final class Gbase8a {
        public String expectedVersion="9.5.3";
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Gbase8aMaterializer.ExportBaseline exportBaseline;
    }
    public static final class Dm {public boolean acknowledgeTextConversions=false;}
    public static final class ClickHouse {
        public ClickHouseIndexPlan.Mode secondaryIndexes=ClickHouseIndexPlan.Mode.NONE;
        public int connectTimeoutMillis=5000,requestTimeoutMillis=30000,maximumRequestBytes=16*1024*1024,maximumResponseBytes=1024*1024,maxMessageBytes=4*1024*1024;
        public boolean autoCreate=true;
        public int keeperReplicas;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ClickHouseMaterializer.BackupBaseline backupBaseline;
    }
    public static final class Hive {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public HiveMaterializer.HdfsBaseline hdfsBaseline;
        public boolean autoCreate=true,acknowledgeIndexOmission=false;
        public int queryTimeoutSeconds=300,maximumSqlBytes=4*1024*1024,maximumResponseBytes=16*1024*1024,maxMessageBytes=1024*1024;
    }
    public static final class Doris {
        public String loadUrl;
        public List<String> redirectOrigins=new ArrayList<>();
        public DorisIndexPlan.Mode secondaryIndexes=DorisIndexPlan.Mode.INVERTED;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public DorisMaterializer.ParquetBaseline parquetBaseline;
        public int replicas=3,buckets=4,connectTimeoutMillis=5000,requestTimeoutMillis=30000,maximumRequestBytes=16*1024*1024,maximumResponseBytes=1024*1024,maxMessageBytes=4*1024*1024;
        public boolean autoCreate=true;
    }
    public static final class Messaging {
        public List<String> endpoints=new ArrayList<>();
        public int connectTimeoutMillis=5000,requestTimeoutMillis=10000,maxMessageBytes=1024*1024,replicas=1,minimumRetentionHours=87600;
        public boolean autoCreate=true;
        public String stream,token,topic,adminUrl,cluster,broker,queueType="quorum",securityProtocol="PLAINTEXT",saslMechanism="PLAIN";
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String tlsTrustCertsFilePath;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String listenerName;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public List<String> rocketmqControllerEndpoints;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public KafkaNotice recoveryNotice;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public KafkaPhysicalReceipt.Topic physicalTopic;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean kafkaAppend;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean rabbitReceiptStream;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public int superStreamPartitions;
        public String rabbitOfflineOrigin;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String rabbitOfflineOwnerNode;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean pulsarDedicatedTopic;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean gapNotice;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean retainPublicationAttempts;
    }
    public static final class KafkaNotice {
        public String controlTopic,clusterSha256,topicId,reservationId;
    }
    private static ObjectMapper yaml(){return new ObjectMapper(YAMLFactory.builder().enable(com.fasterxml.jackson.core.StreamReadFeature.STRICT_DUPLICATE_DETECTION).build());}
    public static boolean hasCurrentFormat(JsonNode document) {
        return document != null && document.isObject()
                && document.path("formatVersion").isInt()
                && document.path("formatVersion").intValue() == FORMAT_VERSION;
    }
    public static void requireCurrentFormat(JsonNode document) {
        if (!hasCurrentFormat(document)) throw new IllegalArgumentException("PIPELINE_FORMAT_UNSUPPORTED");
    }
    public static PipelineConfig load(Path file)throws Exception{
        return parse(new String(Files.readAllBytes(file),StandardCharsets.UTF_8),file.toAbsolutePath().getParent());
    }
    public static PipelineConfig parse(String value,Path directory)throws Exception{
        return parse(value,directory,System::getenv);
    }
    public static PipelineConfig parse(String value, Path directory, java.util.function.Function<String,String> environment) throws Exception {
        ObjectMapper mapper=yaml();
        JsonNode document=mapper.readTree(value);
        requireCurrentFormat(document);
        PipelineConfig c=mapper.treeToValue(document,PipelineConfig.class);
        c.base=directory.toAbsolutePath().normalize();
        if (c.source != null) {
            c.source.password = Config.env(c.source.password, environment);
            if (c.source.oracle != null) {
                if (c.source.oracle.root != null) c.source.oracle.root.environment(environment);
                if (c.source.oracle.pdb != null) c.source.oracle.pdb.environment(environment);
            }
        }
        if (c.journal != null) {
            c.implicitExternalJournalNamespace = "EXTERNAL".equals(c.journal.mode)
                    && !document.path("journal").has("namespace");
            c.journal.password = Config.env(c.journal.password, environment);
        }
        if (c.targets != null) for (Target target : c.targets) if (target != null) {
            target.password = Config.env(target.password, environment);
            if (target.messaging != null) target.messaging.token = Config.env(target.messaging.token, environment);
        }
        c.nodeId = Config.env(c.nodeId, environment);
        c.validate();
        return c;
    }
    public static Storage readExternalHandoffJournal(String activeYaml, java.util.function.Function<String,String> environment) throws Exception {
        ObjectMapper mapper=yaml();
        JsonNode document=mapper.readTree(activeYaml);
        requireCurrentFormat(document);
        Storage storage=mapper.treeToValue(document.path("journal"),Storage.class);
        if(storage==null||!storage.splitStoreHandoff||!storage.managedWriter||!"EXTERNAL".equals(storage.mode)
                ||storage.product!=TargetProduct.POSTGRESQL||storage.username==null||storage.username.isBlank())
            throw new IllegalArgumentException("HANDOFF_SPLIT_PROFILE_INVALID");
        storage.password=Config.env(storage.password,environment);
        return storage;
    }

    public static String driver(TargetProduct product){if(product!=null&&(product.mysqlDialect()||product==TargetProduct.DORIS||product==TargetProduct.STARROCKS))return "com.mysql.cj.jdbc.Driver";if(product==TargetProduct.ORACLE)return OracleSinkProfile.DRIVER;if(product==TargetProduct.SQLSERVER)return SqlServerSinkProfile.DRIVER;if(product!=null&&(product==TargetProduct.POSTGRESQL||product==TargetProduct.APACHE_AGE||product.mppPostgres()))return "org.postgresql.Driver";if(product==TargetProduct.SAP_HANA)return "com.sap.db.jdbc.Driver";if(product!=null&&product.gaussFamily())return "io.github.rivomesh.gaussdb.jdbc.Driver";if(product==TargetProduct.GBASE_8C)return "com.gbase8c.Driver";if(product==TargetProduct.GBASE_8S)return "com.gbasedbt.jdbc.Driver";if(product==TargetProduct.GBASE_8A)return Gbase8aMaterializer.DRIVER;if(product==TargetProduct.KINGBASE)return "com.kingbase8.Driver";if(product==TargetProduct.DM)return "dm.jdbc.driver.DmDriver";if(product==TargetProduct.IBM_DB2)return Db2Profile.DRIVER;throw new IllegalArgumentException("PRODUCT_NOT_ENABLED");}
    private static void id(String value){if(value==null||!value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))throw new IllegalArgumentException("PIPELINE_ID_INVALID");}
    static void url(TargetProduct product,String url){
        if (product == TargetProduct.PARQUET) {
            ParquetFiles.dataset(url);
            return;
        }
        if (product == TargetProduct.QDRANT) {
            QdrantHttp.address(url);
            return;
        }
        if (product == TargetProduct.OPENSEARCH) {
            OpenSearchHttp.address(url);
            return;
        }
        String productId = product == null ? null : product.name();
        if (StatefulTargets.supports(productId)) {
            StatefulTargets.require(productId).validateEndpoint(url);
            return;
        }
        driver(product);
        if (product == TargetProduct.IBM_DB2) {
            if (!Db2Profile.validAddress(url)) throw new IllegalArgumentException("TARGET_URL_INVALID");
            return;
        }
        if (product == TargetProduct.ORACLE) {
            if (!OracleJdbcAddress.isValid(url)) throw new IllegalArgumentException("TARGET_URL_INVALID");
            return;
        }
        String prefix = switch (product) {
            case MYSQL, POLARDB, MARIADB, PERCONA_SERVER, TIDB, OCEANBASE, DORIS, STARROCKS -> "jdbc:mysql://";
            case SAP_HANA -> "jdbc:sap://";
            case SQLSERVER -> "jdbc:sqlserver://";
            case GBASE_8S -> "jdbc:gbasedbt-sqli://";
            case GBASE_8A -> "jdbc:gbase://";
            case GBASE_8C -> "jdbc:gbase8c://";
            case KINGBASE -> "jdbc:kingbase8://";
            case DM -> "jdbc:dm://";
            default -> "jdbc:postgresql://";
        };
        if (url == null || !url.startsWith(prefix)) throw new IllegalArgumentException("TARGET_URL_INVALID");
    }
    public static boolean externalJournalProduct(TargetProduct product) {
        return product == TargetProduct.MYSQL || product == TargetProduct.OCEANBASE || product != null && product.mysqlVariant() || product == TargetProduct.POSTGRESQL || product == TargetProduct.GAUSS
                || product == TargetProduct.OPENGAUSS || product == TargetProduct.ORACLE || product == TargetProduct.GAUSSDB
                || product == TargetProduct.KINGBASE || product == TargetProduct.GBASE_8C || product == TargetProduct.IBM_DB2 || product == TargetProduct.DM
                || product != null && product.mppPostgres();
    }
    public boolean perconaCaptures() {
        return "PERCONA_SERVER".equals(effectiveSourceType()) && !onlySnapshots();
    }

    public Config.Source perconaCaptureSource() {
        URI address = URI.create(source.jdbc.url.substring(5));
        if (address.getHost() == null || address.getUserInfo() != null || address.getFragment() != null)
            throw new IllegalArgumentException("PERCONA_CAPTURE_ADDRESS_INVALID");
        var mysql = new Config.Source();
        mysql.type = "PERCONA_SERVER";
        mysql.host = address.getHost();
        mysql.port = address.getPort() < 0 ? 3306 : address.getPort();
        mysql.topology = "ASYNC";
        mysql.expectedVersion = "8.4";
        mysql.username = source.username;
        mysql.password = source.password;
        mysql.clusterId = source.clusterId;
        mysql.serverId = source.serverId;
        mysql.healthCheckMillis = source.healthCheckMillis;
        mysql.binlogIdleTimeoutMillis = source.binlogIdleTimeoutMillis;
        mysql.jdbcOptions = address.getRawQuery() == null ? "" : address.getRawQuery();
        String tls = MysqlCaptureTls.mode(address.getRawQuery());
        mysql.sslMode = tls == null ? "PREFERRED" : tls;
        mysql.validateMysql(maxTransactionRows);
        return mysql;
    }

    public String effectiveSourceType(){
        return source == null || source.type == null ? "MYSQL" : source.type;
    }
    public JournalWriterAssignment.CutProof verifyHandoffCut(JournalWriterAssignment.ExpectedCut expected)throws Exception{
        return JournalWriterAssignment.verifyExistingCut(this,expected,generation->PipelineSources.open(this,generation));
    }
    public JournalWriterAssignment.CutProof inspectManagedHandoffCut() throws Exception {
        return JournalWriterAssignment.inspectManagedCut(this, generation -> PipelineSources.open(this, generation));
    }
    public void verifyOriginalFreeze(JournalWriterAssignment.CutProof cut,JournalWriterAssignment.OriginalFreeze freeze)throws Exception{
        JournalWriterAssignment.verifyFrozenOriginal(this,cut,freeze,generation->PipelineSources.open(this,generation));
    }
    public JournalWriterAssignment.TargetFence fenceParkedHandoff(java.sql.Connection control,String previousAssignment,
            JournalWriterAssignment.CutProof proof,JournalWriterAssignment.FenceAuthorization authorize)throws Exception{
        return JournalWriterAssignment.fenceParkedRecipient(control,this,previousAssignment,proof,
                generation->PipelineSources.open(this,generation),authorize);
    }
    public void admitParkedHandoff(java.sql.Connection control,String previousAssignment,JournalWriterAssignment.CutProof proof,
            JournalWriterAssignment.FenceAuthorization authorize,JournalWriterAssignment.TargetFence approved,
            boolean allowCommittedAdmission)throws Exception{
        JournalWriterAssignment.admitParkedRecipient(control,this,previousAssignment,proof,
                generation->PipelineSources.open(this,generation),authorize,approved,allowCommittedAdmission);
    }
    public void validate(){
        if(formatVersion!=FORMAT_VERSION)throw new IllegalArgumentException("PIPELINE_FORMAT_UNSUPPORTED");
        if(source==null||targets==null||targets.isEmpty()||journal==null||databases==null||databases.isEmpty())throw new IllegalArgumentException("PIPELINE_CONFIG_INVALID");id(pipelineId);id(nodeId);
        Set<String> db=new TreeSet<>();for(String name:databases)if(name==null||name.isEmpty()||name.indexOf('\0')>=0||!db.add(name))throw new IllegalArgumentException("DATABASE_LIST_INVALID");
        if(chunkSize<1||chunkSize>10000||leaseMillis<3000||heartbeatMillis<100||heartbeatMillis>leaseMillis/3||pollIntervalMillis<10||retryDelayMillis<10||journal.maxBytes<1)throw new IllegalArgumentException("PIPELINE_LIMIT_INVALID");
        if(sourceTables==null)throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
        if(!sourceTables.isEmpty()){
            boolean supported = Set.of("MYSQL","POSTGRESQL",OpenGaussCdcSource.TYPE,GaussDbSnapshotSource.TYPE,
                    Db2SnapshotSource.TYPE,"HIVE",MongoSnapshotSource.TYPE,RedisKeyValueSource.TYPE,HBaseSnapshotSource.TYPE,OpenSearchSnapshotSource.TYPE,QdrantSnapshotSource.TYPE,ApacheAgeSnapshotSource.TYPE,ParquetSnapshotSource.TYPE).contains(effectiveSourceType())
                    || VendorJdbcSnapshotSource.supports(effectiveSourceType())
                    || CatalogSnapshotSource.supports(effectiveSourceType())
                    || PipelineFileSnapshots.selected(this);
            if (!supported || !sourceTables.keySet().equals(db))
                throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
            for(List<String> names:sourceTables.values())
                if(names==null||names.isEmpty()||names.stream().anyMatch(name->name==null||name.isBlank()||name.indexOf(0)>=0)
                        ||new HashSet<>(names).size()!=names.size())
                    throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
        }
        PipelineSources.validate(this);
        if (gaussDdlPolicy != null && !gaussDbHistoricalStart())
            throw new IllegalArgumentException("GAUSSDB_DDL_PROFILE_UNSUPPORTED");
        if(mysqlStartGtidSet!=null){
            if(!"MYSQL".equals(effectiveSourceType())||source.expectedVersion==null
                    ||!source.expectedVersion.matches("8[.]4(?:[.][0-9]{1,3})?")
                    ||!historicalMessageTargets())
                throw new IllegalArgumentException("MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE");
            mysqlStartGtidSet="GROUP_REPLICATION".equals(source.topology)
                    ?MysqlHistoricalStart.groupSet(mysqlStartGtidSet)
                    :MysqlHistoricalStart.prefix(mysqlStartGtidSet).set();
        }
        if(sqlServerHistoricalStart()&&!historicalMessageTargets())
            throw new IllegalArgumentException("SQLSERVER_HISTORICAL_START_UNSUPPORTED_PROFILE");
        if(oracleHistoricalStart()&&!oracleHistoricalMessageProfile())
            throw new IllegalArgumentException("ORACLE_HISTORICAL_START_UNSUPPORTED_PROFILE");
        if(postgresHistoricalStart()&&!historicalMessageTargets())
            throw new IllegalArgumentException("POSTGRESQL_HISTORICAL_START_UNSUPPORTED_PROFILE");
        if (postgresHistoricalStart()) HistoricalStarts.require(effectiveSourceType());
        if (gaussDbHistoricalStart()) {
            if (gaussDbPostgresHistoricalStart()) {
                if (!gaussDbPostgresTargets())
                    throw new IllegalArgumentException("GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET");
            } else if (!historicalMessageTargets()) {
                throw new IllegalArgumentException("GAUSSDB_CDC_REQUIRES_INCREMENTAL_MESSAGE_TARGETS");
            }
        }
        Set<String> ids=new HashSet<>(),destinations=new HashSet<>(),mapped=new TreeSet<>();
        Set<String> routedNamespaces=new HashSet<>(),targetMetadata=new HashSet<>();
        Set<String> kafkaBusinessTopics=new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Set<String> kafkaControlTopics=new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Set<KafkaPhysicalReceipt.Topic> fixedBusinessTopics=new HashSet<>(),fixedControlTopics=new HashSet<>();
        for(Target t:targets){
            if(t==null)throw new IllegalArgumentException("TARGET_REQUIRED");id(t.id);if(!ids.add(t.id))throw new IllegalArgumentException("DUPLICATE_TARGET_ID");
            if (t.connectorKind != null && !Set.of("JDBC", "ANALYTICAL", SnapshotFileProvider.KIND).contains(t.connectorKind))
                throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
            if (t.providedFile())
                PipelineFileSnapshots.validateTarget(this, t);
            else if (SnapshotFileProvider.KIND.equals(t.connectorKind)) {
                if (t.providerProduct == null || t.providedJdbc() || t.providedAnalytical())
                    throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
                SnapshotFiles.require(t.productId());
                throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
            } else if (t.providedAnalytical())
                validateProvidedAnalytical(t);
            else if ("ANALYTICAL".equals(t.connectorKind))
                throw new IllegalArgumentException(t.providerProduct == null || t.providedJdbc()
                        ? "TARGET_CONNECTOR_KIND_INVALID" : "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED");
            else if (t.providedJdbc())
                validateProvidedJdbc(t);
            else if ("JDBC".equals(t.connectorKind))
                throw new IllegalArgumentException(t.providerProduct == null
                        ? "JDBC_TARGET_PROFILE_UNSUPPORTED" : "JDBC_TARGET_PROVIDER_NOT_INSTALLED");
            else if (t.product == TargetProduct.PROVIDED_MESSAGE)
                validateProvidedMessage(t,destinations);
            else if (t.connectorOptions != null)
                throw new IllegalArgumentException("MESSAGE_CONNECTOR_OPTIONS_ON_LEGACY_TARGET");
            if (t.product == TargetProduct.GAUSSDB && !Set.of("MYSQL","GAUSSDB","POSTGRESQL").contains(effectiveSourceType()))
                throw new IllegalArgumentException("GAUSSDB_SOURCE_TARGET_PROFILE_UNAVAILABLE");
            if (t.product == TargetProduct.IBM_DB2 && (!Set.of("MYSQL","POSTGRESQL",Db2SnapshotSource.TYPE).contains(effectiveSourceType())
                    || t.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY || t.reuseBusinessStructure()))
                throw new IllegalArgumentException("DB2_TARGET_PROFILE_UNSUPPORTED");
            if (t.product.mppPostgres() && (t.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                    || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS
                    || !"POSTGRESQL".equals(effectiveSourceType())))
                throw new IllegalArgumentException("MPP_TARGET_PROFILE_UNSUPPORTED");
            if (t.product == TargetProduct.PARQUET) {
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() != SyncMode.SNAPSHOT_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty())
                        || journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal)
                    throw new IllegalArgumentException("PARQUET_TARGET_SNAPSHOT_ONLY");
                if (t.mappings == null || t.mappings.size() != 1 || !JdbcSink.DEFAULT_METADATA_NAMESPACE.equals(t.metadataSchema)
                        || !ParquetSnapshotSink.prefix(t.mappings.values().iterator().next()))
                    throw new IllegalArgumentException("PARQUET_TARGET_PREFIX_REQUIRED");
            }
            if (t.product == TargetProduct.APACHE_AGE) {
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() != SyncMode.SNAPSHOT_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty())
                        || journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal)
                    throw new IllegalArgumentException("AGE_TARGET_SNAPSHOT_ONLY");
                if (t.mappings == null || t.mappings.size() != 1 || !JdbcSink.DEFAULT_METADATA_NAMESPACE.equals(t.metadataSchema)
                        || !ApacheAgeJdbc.graphName(t.mappings.values().iterator().next()))
                    throw new IllegalArgumentException("AGE_TARGET_GRAPH_NAME_REQUIRED");
            }
            if (t.product == TargetProduct.QDRANT) {
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() != SyncMode.SNAPSHOT_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty())
                        || journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal)
                    throw new IllegalArgumentException("QDRANT_TARGET_SNAPSHOT_ONLY");
                if (t.mappings == null || t.mappings.size() != 1 || !JdbcSink.DEFAULT_METADATA_NAMESPACE.equals(t.metadataSchema)
                        || !QdrantSnapshotSink.prefix(t.mappings.values().iterator().next()))
                    throw new IllegalArgumentException("QDRANT_TARGET_PREFIX_REQUIRED");
                if (t.qdrant == null || t.qdrant.dimensions < 1 || t.qdrant.dimensions > QdrantHttp.MAX_DIMENSIONS)
                    throw new IllegalArgumentException("QDRANT_VECTOR_DIMENSION_REQUIRED");
            } else if (t.qdrant != null) {
                throw new IllegalArgumentException("QDRANT_OPTIONS_REQUIRE_QDRANT_TARGET");
            }
            if (t.product == TargetProduct.OPENSEARCH) {
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() != SyncMode.SNAPSHOT_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty())
                        || journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal)
                    throw new IllegalArgumentException("OPENSEARCH_TARGET_SNAPSHOT_ONLY");
                if (t.mappings == null || t.mappings.size() != 1 || !JdbcSink.DEFAULT_METADATA_NAMESPACE.equals(t.metadataSchema)
                        || !OpenSearchSnapshotSink.prefix(t.mappings.values().iterator().next()))
                    throw new IllegalArgumentException("OPENSEARCH_TARGET_PREFIX_REQUIRED");
            }
            if (t.product == TargetProduct.STARROCKS) {
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() != SyncMode.SNAPSHOT_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty()))
                    throw new IllegalArgumentException("STARROCKS_SNAPSHOT_PROFILE_UNSUPPORTED");
                url(TargetProduct.STARROCKS, t.url);
                StarRocksSnapshotSink.identifier(t.metadataSchema);
                if (t.mappings != null) t.mappings.values().forEach(StarRocksSnapshotSink::identifier);
            }
            if (StatefulTargets.supports(t.productId())) {
                var provider = StatefulTargets.require(t.productId());
                if (!"POSTGRESQL".equals(effectiveSourceType()) || t.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                        || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS || t.reuseBusinessStructure()
                        || t.explicitTablesOnly || (t.tableRoutes != null && !t.tableRoutes.isEmpty())
                        || journal.managedWriter || journal.splitStoreHandoff || journal.replicateLocalJournal)
                    throw new IllegalArgumentException(t.productId() + "_TARGET_PROFILE_UNSUPPORTED");
                provider.validateSettings(t.statefulSettings(null, null), chunkSize);
            }
            if (t.product == TargetProduct.IBM_MQ && !"MYSQL".equals(effectiveSourceType()))
                throw new IllegalArgumentException("IBM_MQ_TARGET_SOURCE_PROFILE_UNAVAILABLE");
            if (t.product == TargetProduct.EMQX && !"MYSQL".equals(effectiveSourceType()))
                throw new IllegalArgumentException("EMQX_SOURCE_PROFILE_UNAVAILABLE");
            if (t.product == TargetProduct.RABBITMQ_STREAM && !Set.of("MYSQL", "POSTGRESQL", "ORACLE", "SQLSERVER", "ROCKETMQ").contains(effectiveSourceType()))
                throw new IllegalArgumentException("RABBIT_STREAM_TARGET_SOURCE_PROFILE_UNAVAILABLE");
            if (t.reuseBusinessStructure() && (t.product != TargetProduct.POSTGRESQL && t.product != TargetProduct.MYSQL
                    || t.tableRoutes != null && t.tableRoutes.stream().anyMatch(route -> route != null && route.sharded())))
                throw new IllegalArgumentException("TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED");
            if(t.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY){
                boolean messageStart=t.product!=null&&t.product.messaging()
                        &&(t.messaging==null||!t.messaging.retainPublicationAttempts);
                boolean existingDatabase=(t.product==TargetProduct.POSTGRESQL&&(gaussDbPostgresHistoricalStart()||perconaCaptures()||Set.of("MYSQL","POSTGRESQL","KAFKA","REDIS_STREAMS","PULSAR","NATS_JETSTREAM","RABBITMQ_STREAM","RABBITMQ_QUEUE","ROCKETMQ","ACTIVEMQ_ARTEMIS","ACTIVEMQ_CLASSIC","EMQX","IBM_MQ").contains(effectiveSourceType()))
                        ||(t.product==TargetProduct.MYSQL||t.product==TargetProduct.SQLSERVER||t.product==TargetProduct.GAUSS
                                ||t.product==TargetProduct.OPENGAUSS||t.product==TargetProduct.KINGBASE||t.product==TargetProduct.GBASE_8C
                                ||t.product==TargetProduct.OCEANBASE||t.product==TargetProduct.ORACLE
                                ||t.product==TargetProduct.GBASE_8S||t.product==TargetProduct.DM)
                                &&"MYSQL".equals(effectiveSourceType()))
                        &&!t.postgresExistingForeignKeys&&t.uniquePolicy==JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;
                boolean newClickHouse = t.product == TargetProduct.CLICKHOUSE && "MYSQL".equals(effectiveSourceType())
                        && (t.clickhouse == null || t.clickhouse.autoCreate && t.clickhouse.keeperReplicas == 0);
                boolean dorisBaseline = t.product == TargetProduct.DORIS && t.doris != null
                        && t.doris.parquetBaseline != null && "MYSQL".equals(effectiveSourceType());
                boolean gbase8aBaseline=t.product==TargetProduct.GBASE_8A&&t.gbase8a!=null
                        &&t.gbase8a.exportBaseline!=null&&"MYSQL".equals(effectiveSourceType());
                boolean hiveBaseline=t.product==TargetProduct.HIVE&&t.hive!=null
                        &&t.hive.hdfsBaseline!=null&&"MYSQL".equals(effectiveSourceType());
                if(!messageStart&&!existingDatabase&&!newClickHouse&&!dorisBaseline&&!gbase8aBaseline&&!hiveBaseline)
                    throw new IllegalArgumentException("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE");
            }
            if(t.clickhouse!=null && t.clickhouse.backupBaseline!=null
                    && (t.product!=TargetProduct.CLICKHOUSE || !"MYSQL".equals(effectiveSourceType())
                    || t.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY || !t.clickhouse.autoCreate
                    || t.clickhouse.keeperReplicas!=0 || t.clickhouse.secondaryIndexes!=ClickHouseIndexPlan.Mode.NONE
                    || !t.explicitTablesOnly || t.tableRoutes==null || t.tableRoutes.size()!=1))
                throw new IllegalArgumentException("CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED");
            if(t.doris!=null && t.doris.parquetBaseline!=null
                    && (t.product!=TargetProduct.DORIS || !"MYSQL".equals(effectiveSourceType())
                    || t.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY || !t.doris.autoCreate
                    || t.doris.replicas!=1 || t.doris.buckets!=1 || !t.explicitTablesOnly || t.tableRoutes==null
                    || t.tableRoutes.size()!=1 || t.tableRoutes.getFirst().sharded()))
                throw new IllegalArgumentException("DORIS_PARQUET_BASELINE_PROFILE_UNSUPPORTED");
            if(t.hive!=null&&t.hive.hdfsBaseline!=null
                    &&(t.product!=TargetProduct.HIVE||!"MYSQL".equals(effectiveSourceType())||mysqlStartGtidSet!=null
                    ||t.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY||!t.hive.autoCreate||!"LOCAL".equals(journal.mode)
                    ||journal.replicateLocalJournal||!t.explicitTablesOnly||t.tableRoutes==null||t.tableRoutes.size()!=1
                    ||t.tableRoutes.getFirst().sharded()))
                throw new IllegalArgumentException("HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED");
            if(t.gbase8a!=null&&t.gbase8a.exportBaseline!=null
                    &&(t.product!=TargetProduct.GBASE_8A||!"MYSQL".equals(effectiveSourceType())
                    ||t.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY||!"LOCAL".equals(journal.mode)
                    ||journal.replicateLocalJournal||!t.explicitTablesOnly||t.tableRoutes==null||t.tableRoutes.size()!=1
                    ||t.tableRoutes.getFirst().sharded()))
                throw new IllegalArgumentException("GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED");
            if(t.postgresExistingForeignKeys&&(t.product!=TargetProduct.POSTGRESQL||!"POSTGRESQL".equals(effectiveSourceType())))
                throw new IllegalArgumentException("POSTGRESQL_FOREIGN_KEY_PROFILE_REQUIRED");
            if(t.product!=TargetProduct.DM&&t.dm!=null)throw new IllegalArgumentException("DM_OPTIONS_ON_OTHER_TARGET");if(t.product==TargetProduct.DM&&t.dm==null)t.dm=new Dm();
            if(t.product!=TargetProduct.GBASE_8A&&t.gbase8a!=null)throw new IllegalArgumentException("GBASE8A_OPTIONS_ON_OTHER_TARGET");
            boolean messaging=t.product!=null&&t.product.messaging();if(t.product!=TargetProduct.HIVE&&t.hive!=null)throw new IllegalArgumentException("HIVE_OPTIONS_ON_OTHER_TARGET");if(t.product!=TargetProduct.DORIS&&t.doris!=null)throw new IllegalArgumentException("DORIS_OPTIONS_ON_OTHER_TARGET");if(t.product==TargetProduct.HIVE){if(t.hive==null||t.doris!=null||t.clickhouse!=null||t.messaging!=null||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS||t.hive.maxMessageBytes<1024||t.hive.maxMessageBytes>16*1024*1024)throw new IllegalArgumentException("HIVE_CONFIG_INVALID");try(HiveSqlClient ignored=new HiveSqlClient(t.url,t.username,t.password,t.hive.queryTimeoutSeconds,t.hive.maximumSqlBytes,t.hive.maximumResponseBytes)){} }else if(t.product==TargetProduct.DORIS&&!t.providedAnalytical()){if(t.doris==null||t.doris.redirectOrigins==null||t.clickhouse!=null||t.messaging!=null||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS||t.doris.secondaryIndexes==null||t.doris.replicas<1||t.doris.replicas>5||t.doris.buckets<1||t.doris.buckets>64||t.doris.maxMessageBytes<1024||t.doris.maxMessageBytes>16*1024*1024)throw new IllegalArgumentException("DORIS_CONFIG_INVALID");try(DorisHttpClient ignored=new DorisHttpClient(dorisHttp(t));DorisSqlClient local=new DorisSqlClient(t.url,t.username,t.password,t.doris.requestTimeoutMillis)){/* Local validation only. */}}else if(t.product==TargetProduct.GBASE_8A){
                if(t.gbase8a==null)t.gbase8a=new Gbase8a();
                if(t.url==null||!t.url.startsWith("jdbc:gbase://")||t.gbase8a.expectedVersion==null
                        ||!t.gbase8a.expectedVersion.matches("9[.]5[.]3(?:[.][0-9]+){0,3}")||t.messaging!=null
                        ||t.clickhouse!=null||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS)
                    throw new IllegalArgumentException("GBASE8A_TARGET_CONFIGURATION_INVALID");
                Gbase8aMaterializer.identifier(t.metadataSchema);
                if(t.mappings!=null){
                    Set<String> uniqueNames=new HashSet<>();
                    for(String schema:t.mappings.values())
                        if(!uniqueNames.add(Gbase8aMaterializer.identifier(schema))
                                ||schema.equalsIgnoreCase(t.metadataSchema))
                            throw new IllegalArgumentException("GBASE8A_TARGET_MAPPING_COLLISION");
                }
            }else if(t.product==TargetProduct.CLICKHOUSE&&!t.providedAnalytical()){if(t.clickhouse==null)t.clickhouse=new ClickHouse();if(t.clickhouse.secondaryIndexes==null||t.messaging!=null||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS||t.clickhouse.maxMessageBytes<1024||t.clickhouse.maxMessageBytes>16*1024*1024)throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");try(ClickHouseHttpClient ignored=new ClickHouseHttpClient(clickHouseHttp(t))){/* Local validation only. */}catch(Exception invalid){throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");}}else if(!t.providedAnalytical()){if(t.clickhouse!=null)throw new IllegalArgumentException("CLICKHOUSE_OPTIONS_ON_OTHER_TARGET");if(messaging)validateMessaging(t);else{if(!t.providedFile())url(t.product,t.url);if(t.messaging!=null)throw new IllegalArgumentException("MESSAGING_OPTIONS_ON_SQL_TARGET");}}
            if((!messaging&&t.product!=TargetProduct.OPENSEARCH&&t.product!=TargetProduct.QDRANT&&t.product!=TargetProduct.PARQUET&&!t.providedFile()&&(t.username==null||t.username.isEmpty()))||t.uniquePolicy==null||t.mappings==null||t.mappings.isEmpty())throw new IllegalArgumentException("TARGET_CONFIG_INVALID");Sql.pg(t.metadataSchema);if(t.product==TargetProduct.CLICKHOUSE)ClickHouseMaterializer.q(t.metadataSchema);if(t.product==TargetProduct.DORIS)DorisMaterializer.databaseName(t.metadataSchema);if(t.product==TargetProduct.HIVE)HiveRows.name(t.metadataSchema);
            if (CatalogSnapshotSource.supports(effectiveSourceType()) && t.product != null && t.product.mysqlDialect()
                    && CatalogSnapshotSource.sameMysqlEndpoint(source.jdbc.url, t.url)
                    && java.util.stream.Stream.concat(t.mappings.values().stream(), java.util.stream.Stream.of(t.metadataSchema))
                            .anyMatch(db::contains))
                throw new IllegalArgumentException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
            if(t.messaging!=null&&t.messaging.retainPublicationAttempts&&!DestinationGapNotice.supports(t)
                    &&!kafkaAttemptProfile(t))
                throw new IllegalArgumentException("PUBLICATION_ATTEMPT_PROFILE_REQUIRED");
            if((t.product==TargetProduct.KAFKA||t.product==TargetProduct.PULSAR&&!t.messaging.pulsarDedicatedTopic)
                    &&!destinations.add(t.product.name()+":"+t.url.toLowerCase(Locale.ROOT)+":"+t.messaging.topic))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            if(t.product==TargetProduct.KAFKA)kafkaBusinessTopics.add(t.messaging.topic);
            if(t.messaging!=null&&t.messaging.kafkaAppend&&!t.fixedKafkaAppend())
                throw new IllegalArgumentException("KAFKA_FIXED_TOPIC_PROFILE_INVALID");
            if(t.messaging!=null&&t.messaging.physicalTopic!=null) {
                boolean append=t.fixedKafkaAppend()&&"MYSQL".equals(effectiveSourceType())
                        &&"EXTERNAL".equals(journal.mode)&&journal.product==TargetProduct.POSTGRESQL;
                if(t.product!=TargetProduct.KAFKA||(!kafkaHistoryFromFirstSend&&!append)||t.messaging.autoCreate
                        ||!"SASL_SSL".equals(t.messaging.securityProtocol)||"PLAIN".equals(t.messaging.saslMechanism)
                        ||!fixedBusinessTopics.add(t.messaging.physicalTopic))
                    throw new IllegalArgumentException("KAFKA_PHYSICAL_ROUTE_CONFIG_INVALID");
            }
            if(t.messaging!=null&&t.messaging.recoveryNotice!=null){
                if(t.product!=TargetProduct.KAFKA)throw new IllegalArgumentException("KAFKA_NOTICE_CONFIG_INVALID");
                KafkaNotice notice=t.messaging.recoveryNotice;
                try{
                    new KafkaNoticePlanning.TopicReservation(notice.reservationId,pipelineId,t.id,notice.controlTopic,notice.clusterSha256,notice.topicId);
                }catch(RuntimeException invalid){throw new IllegalArgumentException("KAFKA_NOTICE_CONFIG_INVALID");}
                if(!kafkaControlTopics.add(notice.controlTopic)
                        ||!fixedControlTopics.add(new KafkaPhysicalReceipt.Topic(notice.clusterSha256,notice.topicId)))
                    throw new IllegalArgumentException("KAFKA_NOTICE_TOPIC_COLLISION");
            }
            if (t.product == TargetProduct.IBM_MQ) {
                var address = IbmMqAddress.parse(t.url);
                if (!destinations.add("IBM_MQ:" + address.queueScope() + "\0" + t.messaging.stream))
                    throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            }
            if (t.product == TargetProduct.EMQX
                    && !destinations.add("EMQX:" + EmqxMessagePublisher.address(t.url) + "\0" + t.messaging.topic))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            if(t.product==TargetProduct.REDIS_STREAMS&&!destinations.add("REDIS_STREAMS:"+t.url.toLowerCase(Locale.ROOT)+":"+t.messaging.stream))throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            if(t.product==TargetProduct.RABBITMQ_STREAM){
                var stream=RabbitStreamMessagePublisher.settings(t.url,t.username,t.password,t.messaging.stream,t.messaging.maxMessageBytes);
                var streams = t.messaging.superStreamPartitions == 0 ? List.of(stream.stream())
                        : RabbitStreamIngress.partitionNames(stream.stream(), t.messaging.superStreamPartitions);
                for (var endpoint : stream.endpoints())
                    for (String name : streams)
                        if (!destinations.add("RABBITMQ_STREAM:" + endpoint.host().toLowerCase(Locale.ROOT) + ":" + endpoint.port()
                                + "\u0000" + endpoint.vhost() + "\u0000" + name))
                            throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            }
            boolean gbase8s=t.product==TargetProduct.GBASE_8S;
            if(gbase8s&&(!"MYSQL".equals(effectiveSourceType())||t.mappings.size()!=1
                    ||!t.metadataSchema.matches("[a-z][a-z0-9_]{0,62}")
                    ||!t.metadataSchema.equals(t.mappings.values().iterator().next())))
                throw new IllegalArgumentException("GBASE8S_ONE_LOGGED_DATABASE_REQUIRED");
            Set<String> local=new HashSet<>();for(Map.Entry<String,String> mapping:t.mappings.entrySet()){
                if(!db.contains(mapping.getKey()))throw new IllegalArgumentException("UNDECLARED_SOURCE_DATABASE");Sql.pg(mapping.getValue());if(t.product==TargetProduct.CLICKHOUSE)ClickHouseMaterializer.q(mapping.getValue());if(t.product==TargetProduct.DORIS)DorisMaterializer.databaseName(mapping.getValue());if(t.product==TargetProduct.HIVE)HiveRows.name(mapping.getValue());
                boolean reservedJetStream=t.product==TargetProduct.NATS_JETSTREAM&&JetStreamReservedRoutes.name(t.messaging.stream);
                if(messaging&&!(reservedJetStream?JetStreamReservedRoutes.name(mapping.getValue())
                        :mapping.getValue().matches("[A-Za-z][A-Za-z0-9_]{0,62}")))throw new IllegalArgumentException("MESSAGE_NAMESPACE_INVALID");
                if((!messaging&&!gbase8s&&t.metadataSchema.equalsIgnoreCase(mapping.getValue()))||!local.add(mapping.getValue().toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
                mapped.add(mapping.getKey());
            }
            TableRouting routing=t.routing();
            if(routing.configured()&&(t.postgresExistingForeignKeys||journal.splitStoreHandoff))
                throw new IllegalArgumentException("TABLE_ROUTING_PROFILE_UNSUPPORTED");
            if(t.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded)
                    &&(!"MYSQL".equals(effectiveSourceType())||t.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY
                    ||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS||journal.managedWriter||journal.replicateLocalJournal))
                throw new IllegalArgumentException("HASH_SHARD_PROFILE_UNSUPPORTED");
            if(!t.product.singleMessageLog()){
                var scopes=new HashSet<String>();
                for(String namespace:routing.namespaces())scopes.add(namespace.toLowerCase(Locale.ROOT));
                String endpoint=t.url.split("\\?",2)[0].toLowerCase(Locale.ROOT);
                for(String namespace:scopes)if(!destinations.add(endpoint+"\u0000"+namespace))
                    throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            }
            if(!messaging){
                String endpoint=t.url.split("\\?",2)[0].toLowerCase(Locale.ROOT)+"\u0000";
                targetMetadata.add(endpoint+t.metadataSchema.toLowerCase(Locale.ROOT));
                if(!gbase8s){
                    for(var rule:t.tableRoutes){
                        routedNamespaces.add(endpoint+rule.targetNamespace().toLowerCase(Locale.ROOT));
                        if(rule.shardSchemas()!=null)
                            for(String schema:rule.shardSchemas())routedNamespaces.add(endpoint+schema.toLowerCase(Locale.ROOT));
                    }
                }
            }
        }
        if("EXTERNAL".equals(journal.mode)&&journal.url!=null&&journal.namespace!=null)
            targetMetadata.add(journal.url.split("\\?",2)[0].toLowerCase(Locale.ROOT)+"\u0000"+journal.namespace.toLowerCase(Locale.ROOT));
        if(!Collections.disjoint(routedNamespaces,targetMetadata))
            throw new IllegalArgumentException("TABLE_ROUTE_DESTINATION_RESERVED");
        JetStreamReservedRoutes.validate(this);
        validateShardBuckets();
        if(kafkaControlTopics.stream().anyMatch(kafkaBusinessTopics::contains)
                ||fixedControlTopics.stream().anyMatch(fixedBusinessTopics::contains))
            throw new IllegalArgumentException("KAFKA_NOTICE_TOPIC_COLLISION");
        if(!fixedBusinessTopics.isEmpty()&&targets.stream().anyMatch(t->t.product==TargetProduct.KAFKA&&t.messaging.physicalTopic==null))
            throw new IllegalArgumentException("KAFKA_PHYSICAL_ROUTE_REQUIRED_FOR_ALL_TARGETS");
        if(!mapped.equals(db))throw new IllegalArgumentException("SOURCE_DATABASE_WITHOUT_TARGET");
        if (journal.replicateLocalJournal && (!"LOCAL".equals(journal.mode) || kafkaHistoryFromFirstSend
                || targets.stream().anyMatch(target -> !target.product.jdbcSink()))) {
            throw new IllegalArgumentException("DATA_REPLICA_TRANSACTIONAL_TARGET_REQUIRED");
        }
        if(journal.automaticFailover && (!journal.replicateLocalJournal || !"MYSQL".equals(effectiveSourceType())
                || targets.stream().anyMatch(target -> target.product != TargetProduct.POSTGRESQL))) {
            throw new IllegalArgumentException("AUTOMATIC_FAILOVER_PROFILE_UNSUPPORTED");
        }
        if(kafkaHistoryFromFirstSend&&(!"LOCAL".equals(journal.mode)||kafkaBusinessTopics.isEmpty()))
            throw new IllegalArgumentException("KAFKA_HISTORY_ORIGIN_PROFILE_REQUIRED");
        if ((kafkaHistoryFromFirstSend || journal.splitStoreHandoff || journal.replicateLocalJournal)
                && targets.stream().anyMatch(target -> target.effectiveSyncMode() != SyncMode.SNAPSHOT_AND_INCREMENTAL))
            throw new IllegalArgumentException("TARGET_SYNC_MODE_UNSUPPORTED_PROFILE");
        if("EXTERNAL".equals(journal.mode)){
            if(!externalJournalProduct(journal.product))throw new IllegalArgumentException("JOURNAL_PRODUCT_NOT_ENABLED");
            url(journal.product,journal.url);
            if(journal.username==null||journal.username.isBlank())throw new IllegalArgumentException("JOURNAL_USERNAME_REQUIRED");
            Sql.pg(journal.namespace);
            if(journal.product==TargetProduct.ORACLE && (!journal.namespace.matches("[A-Z][A-Z0-9_]{0,62}")
                    || !journal.namespace.equalsIgnoreCase(journal.username)))
                throw new IllegalArgumentException("ORACLE_JOURNAL_OWNER_REQUIRED");
        }
        else if("LOCAL".equals(journal.mode)){Path path=localPath();if(path.toString().indexOf(';')>=0||path.toString().chars().anyMatch(ch->ch<32))throw new IllegalArgumentException("LOCAL_JOURNAL_PATH_INVALID");}
        else throw new IllegalArgumentException("JOURNAL_MODE_INVALID");
        if(journal.managedWriter&&journal.writerAssignment==null)throw new IllegalArgumentException("WRITER_ASSIGNMENT_REQUIRED");
        if(journal.splitStoreHandoff&&!journal.managedWriter)
            throw new IllegalArgumentException("HANDOFF_SPLIT_PROFILE_INVALID");
        if(journal.writerAssignment!=null&&(!JournalWriterAssignment.validId(journal.writerAssignment)
                ||!"EXTERNAL".equals(journal.mode)||journal.product!=TargetProduct.POSTGRESQL
                ||!"MYSQL".equals(effectiveSourceType())||targets.size()>8
                ||targets.stream().anyMatch(target->target.product!=TargetProduct.POSTGRESQL&&target.product!=TargetProduct.MYSQL)))
            throw new IllegalArgumentException("WRITER_ASSIGNMENT_PROFILE_UNSUPPORTED");
    }
    private boolean kafkaAttemptProfile(Target target){
        return target.product==TargetProduct.KAFKA&&kafkaHistoryFromFirstSend
                &&target.messaging.physicalTopic!=null&&target.messaging.recoveryNotice!=null
                &&target.messaging.physicalTopic.clusterSha256().equals(target.messaging.recoveryNotice.clusterSha256);
    }

    private void validateShardBuckets(){
        record Group(String database,String table) {}
        record Assignment(int count,String key,Set<Integer> buckets,Set<String> catalogs) {}
        var partitions=new HashMap<Group,Assignment>();
        for(Target target:targets){
            for(var rule:target.tableRoutes){
                if(rule.shardBucket()==null)continue;
                var group=new Group(rule.sourceDatabase(),rule.sourceTable());
                var plan=partitions.computeIfAbsent(group,unused->
                        new Assignment(rule.shardCount(),rule.shardKey(),new HashSet<>(),new HashSet<>()));
                var properties=org.postgresql.Driver.parseURL(target.url,null);
                String database=properties==null?null:org.postgresql.PGProperty.PG_DBNAME.getOrDefault(properties);
                if(database==null||database.isBlank()||rule.shardCount()!=plan.count()||!rule.shardKey().equals(plan.key())
                        ||!plan.buckets().add(rule.shardBucket())||!plan.catalogs().add(database.toLowerCase(Locale.ROOT)))
                    throw new IllegalArgumentException("SHARD_BUCKET_ASSIGNMENT_INVALID");
            }
        }
        if(partitions.values().stream().anyMatch(plan->plan.count()!=plan.buckets().size()))
            throw new IllegalArgumentException("SHARD_BUCKET_ASSIGNMENT_INCOMPLETE");
    }

    private void validateProvidedAnalytical(Target target) {
        if (target.connectorKind != null && !"ANALYTICAL".equals(target.connectorKind))
            throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
        if (!"MYSQL".equals(effectiveSourceType()) || target.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                || !"LOCAL".equals(journal.mode) || journal.replicateLocalJournal || target.reuseBusinessStructure()
                || target.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS
                || target.messaging != null || target.clickhouse != null || target.doris != null
                || target.tableRoutes == null || !target.tableRoutes.isEmpty() || target.explicitTablesOnly)
            throw new IllegalArgumentException("ANALYTICAL_TARGET_PROFILE_UNSUPPORTED");
        var entry = AnalyticalTargets.require(target.productId());
        entry.provider().validateLogin(new io.github.rivomesh.api.AnalyticalTargetProvider.Login(
                target.url, target.username, target.password));
        entry.provider().validateOptions(target.analyticalOptions(entry));
        target.connectorKind = "ANALYTICAL";
    }

    private void validateProvidedJdbc(Target target) {
        if (!Set.of("MYSQL", "POSTGRESQL").contains(effectiveSourceType())
                || target.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                || !"LOCAL".equals(journal.mode) || journal.replicateLocalJournal
                || target.reuseBusinessStructure() || target.postgresExistingForeignKeys
                || target.tableRoutes == null || !target.tableRoutes.isEmpty() || target.explicitTablesOnly)
            throw new IllegalArgumentException("JDBC_TARGET_PROFILE_UNSUPPORTED");
        var policy = target.jdbcPolicy();
        policy.entry().provider().validateEndpoint(target.url);
        policy.entry().provider().validateOptions(policy.options());
        target.connectorKind = "JDBC";
    }

    private void validateProvidedMessage(Target target, Set<String> destinations) {
        var provider = MessageConnectors.require(target.productId());
        if (!Set.of("MYSQL","POSTGRESQL").contains(effectiveSourceType())
                || target.effectiveSyncMode() != SyncMode.SNAPSHOT_AND_INCREMENTAL
                || !"LOCAL".equals(journal.mode) || target.reuseBusinessStructure()
                || target.mappings == null || target.mappings.isEmpty()
                || !target.tableRoutes.isEmpty() || target.explicitTablesOnly)
            throw new IllegalArgumentException("MESSAGE_CONNECTOR_PROFILE_UNSUPPORTED");
        if (target.messaging == null) target.messaging = new Messaging();
        var allowed = new Messaging();
        allowed.connectTimeoutMillis = target.messaging.connectTimeoutMillis;
        allowed.requestTimeoutMillis = target.messaging.requestTimeoutMillis;
        allowed.maxMessageBytes = target.messaging.maxMessageBytes;
        allowed.autoCreate = target.messaging.autoCreate;
        if (!Codec.encode(allowed).equals(Codec.encode(target.messaging)))
            throw new IllegalArgumentException("MESSAGE_CONNECTOR_LEGACY_OPTIONS_UNSUPPORTED");

        provider.provider().validateConnection(target.url,target.username,target.password);
        var settings = target.providedMessageSettings(provider);
        provider.provider().validate(settings);
        String key = provider.provider().destinationKey(settings);
        if (key == null || key.isBlank() || key.length() > 4096)
            throw new IllegalArgumentException("MESSAGE_CONNECTOR_RESOURCE_INVALID");
        if (!destinations.add(target.productId()+"\0"+key))
            throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
    }

    private static void validateMessaging(Target target){
        Messaging m=target.messaging;if(m==null||m.endpoints==null||m.connectTimeoutMillis<100||m.connectTimeoutMillis>120000||m.requestTimeoutMillis<100||m.requestTimeoutMillis>120000||m.maxMessageBytes<1024||m.maxMessageBytes>16*1024*1024||m.replicas<1||m.replicas>5)throw new IllegalArgumentException("MESSAGING_CONFIG_INVALID");
        if (target.product == TargetProduct.PROVIDED_MESSAGE) return;
        if (target.product == TargetProduct.IBM_MQ) {
            IbmMqMessagePublisher.validate(target);
            return;
        }
        if (target.product == TargetProduct.EMQX) {
            EmqxMessagePublisher.validateConnection(target.url, target.username, target.password);
            if (m.autoCreate || m.replicas != 1 || !m.endpoints.isEmpty() || m.token != null || m.stream != null
                    || m.gapNotice || m.retainPublicationAttempts || m.rabbitReceiptStream || m.rabbitOfflineOrigin != null
                    || m.superStreamPartitions != 0 || m.physicalTopic != null || m.recoveryNotice != null
                    || m.rocketmqControllerEndpoints != null || m.tlsTrustCertsFilePath != null
                    || target.effectiveSyncMode() != SyncMode.INCREMENTAL_ONLY)
                throw new IllegalArgumentException("EMQX_INCREMENTAL_PROFILE_REQUIRED");
            EmqxMessagePublisher.validateTopic(m.topic);
            return;
        }
        if(target.product==TargetProduct.RABBITMQ_STREAM){
            RabbitStreamMessagePublisher.settings(target.url,target.username,target.password,m.stream,m.maxMessageBytes);
            if(m.autoCreate||m.stream==null||!m.stream.matches("[A-Za-z][A-Za-z0-9_.-]{0,127}")
                    ||m.replicas!=1||!m.endpoints.isEmpty()||m.token!=null||m.rabbitReceiptStream||m.rabbitOfflineOrigin!=null
                    ||m.rabbitOfflineOwnerNode!=null||m.gapNotice||m.retainPublicationAttempts||m.tlsTrustCertsFilePath!=null
                    ||m.physicalTopic!=null||m.rocketmqControllerEndpoints!=null
                    ||target.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY)
                throw new IllegalArgumentException("RABBIT_STREAM_TARGET_DEDICATED_PROFILE_REQUIRED");
            if (m.superStreamPartitions != 0) RabbitStreamIngress.partitionNames(m.stream, m.superStreamPartitions);
            return;
        }
        if (m.superStreamPartitions != 0) throw new IllegalArgumentException("RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID");
        List<String> addresses=new ArrayList<>();addresses.add(target.url);addresses.addAll(m.endpoints);
        for(String address:addresses)try{java.net.URI uri=new java.net.URI(address);String scheme=uri.getScheme();List<String> schemes=target.product==TargetProduct.RABBITMQ?Arrays.asList("amqp","amqps"):target.product==TargetProduct.KAFKA?Collections.singletonList("kafka"):target.product==TargetProduct.REDIS_STREAMS?Arrays.asList("redis","rediss"):target.product==TargetProduct.PULSAR?Arrays.asList("pulsar","pulsar+ssl"):target.product==TargetProduct.ROCKETMQ?Collections.singletonList("rocketmq"):target.product==TargetProduct.ACTIVEMQ_CLASSIC?Arrays.asList("activemq","activemqs"):target.product==TargetProduct.ACTIVEMQ_ARTEMIS?Arrays.asList("artemis","artemiss"):Arrays.asList("nats","tls");if(uri.getHost()==null||uri.getUserInfo()!=null||uri.getFragment()!=null||uri.getQuery()!=null||!schemes.contains(scheme)||((target.product==TargetProduct.KAFKA||target.product==TargetProduct.PULSAR||target.product==TargetProduct.ROCKETMQ||target.product==TargetProduct.ACTIVEMQ_ARTEMIS||target.product==TargetProduct.ACTIVEMQ_CLASSIC)&&uri.getPath()!=null&&!uri.getPath().isEmpty()))throw new IllegalArgumentException("MESSAGE_ENDPOINT_INVALID");if(target.product==TargetProduct.REDIS_STREAMS&&uri.getPath()!=null&&!uri.getPath().isEmpty()&&!uri.getPath().matches("/[0-9]{1,5}"))throw new IllegalArgumentException("REDIS_DATABASE_INVALID");}
        catch(Exception e){throw new IllegalArgumentException("MESSAGE_ENDPOINT_INVALID");}
        if(target.product==TargetProduct.RABBITMQ&&(!Arrays.asList("quorum","classic").contains(m.queueType)||target.username==null||target.username.isEmpty()))throw new IllegalArgumentException("RABBIT_CONFIG_INVALID");
        if(m.gapNotice&&!DestinationGapNotice.supports(target))
            throw new IllegalArgumentException("DESTINATION_GAP_TARGET_UNSUPPORTED");
        if(m.rabbitReceiptStream){
            try{
                java.net.URI admin=java.net.URI.create(m.adminUrl);
                if(target.product!=TargetProduct.RABBITMQ||target.password==null||target.username.contains(":")
                        ||!("https".equals(admin.getScheme())||"http".equals(admin.getScheme()))
                        ||admin.getHost()==null||admin.getRawUserInfo()!=null||admin.getRawFragment()!=null
                        ||admin.getRawQuery()!=null||!Set.of("","/").contains(admin.getRawPath())
                        ||target.url.startsWith("amqps:")&&!"https".equals(admin.getScheme()))
                    throw new IllegalArgumentException();
            }catch(RuntimeException invalid){throw new IllegalArgumentException("RABBIT_RECEIPT_MANAGEMENT_CONFIG_INVALID");}
        }
        if(m.rabbitOfflineOrigin!=null&&(target.product!=TargetProduct.RABBITMQ||!m.rabbitReceiptStream
                ||m.autoCreate||m.replicas!=1||!m.endpoints.isEmpty()||!"classic".equals(m.queueType)
                ||target.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY||!m.rabbitOfflineOrigin.matches("[a-f0-9]{64}")
                ||!RabbitOfflineAppend.literalLoopback(target.url)||!RabbitOfflineAppend.literalLoopback(m.adminUrl)))
            throw new IllegalArgumentException("RABBIT_OFFLINE_PREPARED_PROFILE_REQUIRED");
        if(m.rabbitOfflineOwnerNode!=null&&(m.rabbitOfflineOrigin==null
                ||!m.rabbitOfflineOwnerNode.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                ||RabbitOfflineAppend.reservedVhost(target.url)==null))
            throw new IllegalArgumentException("RABBIT_OFFLINE_RATIS_OWNER_REQUIRED");
        if(target.product==TargetProduct.NATS_JETSTREAM){
            if(!JetStreamReservedRoutes.name(m.stream)&&(m.stream==null||!m.stream.matches("[A-Za-z][A-Za-z0-9_-]{0,127}")))
                throw new IllegalArgumentException("JETSTREAM_NAME_REQUIRED");
            boolean encrypted=target.url.startsWith("tls:");
            if(m.endpoints.stream().anyMatch(endpoint->endpoint.startsWith("tls:")!=encrypted))
                throw new IllegalArgumentException("JETSTREAM_ENDPOINT_TLS_MISMATCH");
        }
        if(target.product==TargetProduct.REDIS_STREAMS){if(m.stream==null||!m.stream.matches("[A-Za-z][A-Za-z0-9_.:-]{0,127}"))throw new IllegalArgumentException("REDIS_STREAM_NAME_REQUIRED");if(!m.endpoints.isEmpty())throw new IllegalArgumentException("REDIS_SINGLE_ENDPOINT_REQUIRED");}
        if(target.product==TargetProduct.ACTIVEMQ_CLASSIC){
            if(m.stream==null||!m.stream.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")||m.broker==null||!m.broker.matches("[A-Za-z0-9_-]{1,128}")||target.username==null||target.username.isEmpty()||target.password==null||m.replicas!=1||!m.endpoints.isEmpty()||m.token!=null&&!m.token.isEmpty())throw new IllegalArgumentException("CLASSIC_PROFILE_REQUIRES_PLAN");
            try{new ClassicAdminClient(m.adminUrl,target.username,target.password,m.broker,m.connectTimeoutMillis,m.requestTimeoutMillis);if(target.url.startsWith("activemqs:")&&!m.adminUrl.startsWith("https:"))throw new IllegalArgumentException();}catch(Exception invalid){throw new IllegalArgumentException("CLASSIC_ADMIN_CONFIG_INVALID");}
        }
        if(target.product==TargetProduct.ACTIVEMQ_ARTEMIS){
            if(m.stream==null||!m.stream.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")||target.username==null||target.username.isEmpty()||target.password==null||m.broker!=null&&(m.broker.length()>128||m.broker.chars().anyMatch(ch->ch<32)))throw new IllegalArgumentException("ARTEMIS_CONFIG_INVALID");
            if(m.replicas!=1||!m.endpoints.isEmpty()||m.token!=null&&!m.token.isEmpty())throw new IllegalArgumentException("ARTEMIS_PROFILE_REQUIRES_PLAN");
        }
        if(target.product==TargetProduct.ROCKETMQ){
            if(m.topic==null||!m.topic.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")||m.cluster==null||!m.cluster.matches("[A-Za-z0-9_-]{1,127}")||m.broker==null||!m.broker.matches("[A-Za-z0-9_-]{1,127}")||m.minimumRetentionHours<1)throw new IllegalArgumentException("ROCKETMQ_TOPIC_CLUSTER_BROKER_REQUIRED");
            int requiredReplicas=m.rocketmqControllerEndpoints==null?1:2;
            if(m.replicas!=requiredReplicas||target.username!=null&&!target.username.isEmpty()
                    ||target.password!=null&&!target.password.isEmpty()||m.token!=null&&!m.token.isEmpty())
                throw new IllegalArgumentException("ROCKETMQ_PROFILE_REQUIRES_PLAN");
        }
        if(m.rocketmqControllerEndpoints!=null){
            if(target.product!=TargetProduct.ROCKETMQ||m.rocketmqControllerEndpoints.isEmpty()
                    ||m.rocketmqControllerEndpoints.size()>5)
                throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
            Set<String> nativeAddresses=new HashSet<>();
            for(String endpoint:m.rocketmqControllerEndpoints){
                if(!nativeAddresses.add(rocketmqControllerAddress(endpoint)))
                    throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
            }
        }
        if(m.tlsTrustCertsFilePath!=null){
            try{
                boolean kafkaTls = target.product==TargetProduct.KAFKA
                        && Set.of("SSL","SASL_SSL").contains(Objects.toString(m.securityProtocol,""));
                boolean pulsarTls = target.product==TargetProduct.PULSAR && target.url.startsWith("pulsar+ssl:");
                if((!pulsarTls&&!kafkaTls)||!Path.of(m.tlsTrustCertsFilePath).isAbsolute())
                    throw new IllegalArgumentException();
            }catch(IllegalArgumentException invalid){
                throw new IllegalArgumentException(target.product==TargetProduct.KAFKA
                        ?"KAFKA_TLS_TRUST_CONFIG_INVALID":"PULSAR_TLS_TRUST_CONFIG_INVALID");
            }
        }
        if(m.listenerName!=null&&(target.product!=TargetProduct.PULSAR
                ||!io.github.rivomesh.transport.pulsar.PulsarTransport.validListenerName(m.listenerName)))
            throw new IllegalArgumentException("PULSAR_LISTENER_NAME_INVALID");
        if(m.pulsarDedicatedTopic&&(target.product!=TargetProduct.PULSAR||m.replicas!=1
                ||!m.autoCreate||target.effectiveSyncMode()!=SyncMode.INCREMENTAL_ONLY))
            throw new IllegalArgumentException("PULSAR_DEDICATED_TOPIC_PROFILE_REQUIRED");
        if(target.product==TargetProduct.PULSAR){
            if(!io.github.rivomesh.transport.pulsar.PulsarTransport.configuredTopic(m.topic)||m.cluster==null||!m.cluster.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,127}"))throw new IllegalArgumentException("PULSAR_TOPIC_AND_CLUSTER_REQUIRED");
            if(!m.endpoints.isEmpty())throw new IllegalArgumentException("PULSAR_SERVICE_ENDPOINT_REQUIRED");
            if(target.username!=null&&!target.username.isEmpty()||target.password!=null&&!target.password.isEmpty())throw new IllegalArgumentException("PULSAR_TOKEN_AUTH_REQUIRED");
            try{java.net.URI uri=new java.net.URI(m.adminUrl);if(!Arrays.asList("http","https").contains(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getQuery()!=null||uri.getFragment()!=null||uri.getPath()!=null&&!uri.getPath().isEmpty()&&!uri.getPath().equals("/")||target.url.startsWith("pulsar+ssl:")!=uri.getScheme().equals("https"))throw new IllegalArgumentException();}catch(Exception invalid){throw new IllegalArgumentException("PULSAR_ADMIN_ENDPOINT_INVALID");}
        }
        if(target.product==TargetProduct.KAFKA){
            if(m.topic==null||!m.topic.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}")||m.topic.equals(".")||m.topic.equals(".."))throw new IllegalArgumentException("KAFKA_TOPIC_REQUIRED");
            if(!Arrays.asList("PLAINTEXT","SSL","SASL_PLAINTEXT","SASL_SSL").contains(m.securityProtocol)||!Arrays.asList("PLAIN","SCRAM-SHA-256","SCRAM-SHA-512").contains(m.saslMechanism))throw new IllegalArgumentException("KAFKA_SECURITY_INVALID");
            if(m.securityProtocol.startsWith("SASL_")&&(target.username==null||target.username.isEmpty()||target.password==null))throw new IllegalArgumentException("KAFKA_CREDENTIALS_REQUIRED");
        }
    }
    public static String rocketmqControllerAddress(String endpoint){
        try{
            if(endpoint==null||endpoint.length()>384)throw new IllegalArgumentException();
            java.net.URI uri=java.net.URI.create(endpoint);
            if(!"rocketmq".equals(uri.getScheme())||uri.getHost()==null||uri.getRawUserInfo()!=null
                    ||!uri.getRawPath().isEmpty()||uri.getRawQuery()!=null||uri.getRawFragment()!=null
                    ||uri.getPort()<1||uri.getPort()>65535)throw new IllegalArgumentException();
            String host=uri.getHost();
            if(host.indexOf(':')>=0&&!host.startsWith("["))host="["+host+"]";
            return host+":"+uri.getPort();
        }catch(IllegalArgumentException invalid){
            throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
        }
    }
    private Path localPath(){if(journal.path==null||journal.path.trim().isEmpty())throw new IllegalArgumentException("LOCAL_JOURNAL_PATH_REQUIRED");return base.resolve(journal.path).normalize().toAbsolutePath();}
    public JdbcJournal.Settings journalSettings(){JdbcJournal.Settings s=new JdbcJournal.Settings();s.pipelineId=pipelineId;s.namespace=journal.namespace;s.maxPendingBytes=journal.maxBytes;
        s.implicitExternalNamespace=implicitExternalJournalNamespace;
        s.writerAssignment=journal.writerAssignment;s.writerNode=nodeId;s.managedWriter=journal.managedWriter;
        s.leaseMillis=leaseMillis;
        s.snapshotOnlyTargets=targets.stream().filter(target->target.effectiveSyncMode()==SyncMode.SNAPSHOT_ONLY)
                .map(target->target.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        // Publication-only destinations omit snapshot delivery acknowledgments.
        s.incrementalOnlyTargets=targets.stream().filter(Target::usesPublicationStart)
                .map(target->target.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        s.kafkaPublicationTargets=targets.stream().filter(target->target.product==TargetProduct.KAFKA)
                .map(target->target.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        s.kafkaFixedTopics=targets.stream().filter(t->t.product==TargetProduct.KAFKA&&t.messaging.physicalTopic!=null)
                .collect(java.util.stream.Collectors.toUnmodifiableMap(t->t.id,t->t.messaging.physicalTopic));
        s.publicationAttemptTargets=targets.stream()
                .filter(t->t.messaging!=null&&t.messaging.retainPublicationAttempts)
                .map(t->t.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        s.kafkaPhysicalGrant=kafkaPhysicalGrant;
        String type=effectiveSourceType();
        s.mysqlQueryEvidence="MYSQL".equals(type);
        s.oracleDdlEvidence="ORACLE".equals(type);
        s.postgresRelationEvidence="POSTGRESQL".equals(type);
        s.deliveryTiming="POSTGRESQL".equals(type)||"MYSQL".equals(type)&&journal.writerAssignment==null
                &&MysqlCdcSource.originalTimingProfile(source);
        if("LOCAL".equals(journal.mode)){s.driver="org.h2.Driver";s.url="jdbc:h2:file:"+localPath().resolve("rivomesh")+";AUTO_SERVER=TRUE;CACHE_SIZE=4096;WRITE_DELAY=0;LOCK_TIMEOUT=10000";}
        else{s.product=journal.product;s.driver=driver(journal.product);s.url=journal.url;s.username=journal.username;s.password=journal.password;}return s;
    }
    @com.fasterxml.jackson.annotation.JsonIgnore
    KafkaPhysicalReceipt.Grant kafkaPhysicalGrant;
    public JdbcSink.Settings targetSettings(Target target,String generation){JdbcSink.Settings s=new JdbcSink.Settings();s.id=target.id;s.pipelineId=pipelineId;s.generation=generation;s.fingerprint=fingerprint();s.driver=driver(target.product);s.product=target.product;s.jdbcPolicy=target.jdbcPolicy();if(target.product==TargetProduct.DM&&"LOCAL".equals(journal.mode)){s.dmJournalDirectory=localDirectory();s.dmJournalNamespace=journal.namespace;}s.incrementalOnly=target.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY;s.reuseBusinessStructure=target.reuseBusinessStructure();s.url=target.url;s.username=target.username;s.password=target.password;s.metadataSchema=target.metadataSchema;s.uniquePolicy=target.uniquePolicy;s.postgresExistingForeignKeys=target.postgresExistingForeignKeys;s.acknowledgeTextConversions=target.dm!=null&&target.dm.acknowledgeTextConversions;s.databases=new TreeMap<>(target.mappings);s.tableRoutes=List.copyOf(target.tableRoutes);s.explicitTablesOnly=target.explicitTablesOnly;return s;}
    public StatefulTargetProvider.Settings statefulSettings(Target target, String generation) {
        return target.statefulSettings(generation, generation == null ? null : fingerprint());
    }

    public io.github.rivomesh.api.AnalyticalTargetProvider.Settings analyticalSettings(Target target, String generation) {
        if (!target.providedAnalytical()) {
            return switch (target.product) {
                case DORIS -> DorisTargetProvider.fromNative(dorisSettings(target, generation));
                case CLICKHOUSE -> ClickHouseTargetProvider.fromNative(clickHouseSettings(target, generation));
                default -> throw new IllegalArgumentException("ANALYTICAL_TARGET_PROFILE_UNSUPPORTED");
            };
        }
        var entry = AnalyticalTargets.require(target.productId());
        return new io.github.rivomesh.api.AnalyticalTargetProvider.Settings(
                new io.github.rivomesh.api.AnalyticalTargetProvider.Login(target.url, target.username, target.password),
                pipelineId, target.id, generation, fingerprint(), target.metadataSchema, target.mappings,
                target.routing(), RowValues::canonical, target.analyticalOptions(entry));
    }

    public static ClickHouseHttpClient.Settings clickHouseHttp(Target target){ClickHouse o=target.clickhouse==null?new ClickHouse():target.clickhouse;ClickHouseHttpClient.Settings s=new ClickHouseHttpClient.Settings();s.url=target.url;s.username=target.username;s.password=target.password;s.connectTimeoutMillis=o.connectTimeoutMillis;s.requestTimeoutMillis=o.requestTimeoutMillis;s.maximumRequestBytes=o.maximumRequestBytes;s.maximumResponseBytes=o.maximumResponseBytes;s.keeperReplicas=o.keeperReplicas;return s;}
    public ClickHouseMaterializer.Settings clickHouseSettings(Target target,String generation){ClickHouseMaterializer.Settings s=new ClickHouseMaterializer.Settings();s.rowEncoder=RowValues::canonical;s.http=clickHouseHttp(target);s.pipelineId=pipelineId;s.subscriptionId=target.id;s.generation=generation;s.fingerprint=fingerprint();s.metadataDatabase=target.metadataSchema;s.mappings=new TreeMap<>(target.mappings);s.routing=target.routing();s.autoCreate=target.clickhouse==null||target.clickhouse.autoCreate;s.secondaryIndexes=target.clickhouse==null?ClickHouseIndexPlan.Mode.NONE:target.clickhouse.secondaryIndexes;s.backupBaseline=target.clickhouse==null?null:target.clickhouse.backupBaseline;return s;}
    Gbase8aMaterializer.Settings gbase8aSettings(Target target,String generation){
        return new Gbase8aMaterializer.Settings(target.url,target.username,target.password,target.gbase8a.expectedVersion,
                target.metadataSchema,pipelineId,target.id,generation,fingerprint(),Map.copyOf(target.mappings),
                target.routing(),target.gbase8a.exportBaseline);
    }
    public HiveMaterializer.Settings hiveSettings(Target target,String generation){Hive h=target.hive;HiveMaterializer.Settings s=new HiveMaterializer.Settings();s.jdbcUrl=target.url;s.username=target.username;s.password=target.password;s.metadataDatabase=target.metadataSchema;s.pipelineId=pipelineId;s.subscriptionId=target.id;s.generation=generation;s.fingerprint=fingerprint();s.mappings=new TreeMap<>(target.mappings);s.routing=target.routing();s.autoCreate=h.autoCreate;s.acknowledgeIndexOmission=h.acknowledgeIndexOmission;s.queryTimeoutSeconds=h.queryTimeoutSeconds;s.maximumSqlBytes=h.maximumSqlBytes;s.maximumResponseBytes=h.maximumResponseBytes;s.hdfsBaseline=h.hdfsBaseline;return s;}
    public static DorisHttpClient.Settings dorisHttp(Target target){Doris o=target.doris;DorisHttpClient.Settings s=new DorisHttpClient.Settings();s.url=o.loadUrl;s.username=target.username;s.password=target.password==null?"":target.password;s.redirectOrigins=new ArrayList<>(o.redirectOrigins);s.connectTimeoutMillis=o.connectTimeoutMillis;s.requestTimeoutMillis=o.requestTimeoutMillis;s.maximumRequestBytes=o.maximumRequestBytes;s.maximumResponseBytes=o.maximumResponseBytes;return s;}
    public DorisMaterializer.Settings dorisSettings(Target target,String generation){DorisMaterializer.Settings s=new DorisMaterializer.Settings();s.rowEncoder=RowValues::canonical;s.http=dorisHttp(target);s.jdbcUrl=target.url;s.username=target.username;s.password=target.password;s.pipelineId=pipelineId;s.subscriptionId=target.id;s.generation=generation;s.fingerprint=fingerprint();s.metadataDatabase=target.metadataSchema;s.mappings=new TreeMap<>(target.mappings);s.routing=target.routing();s.autoCreate=target.doris.autoCreate;s.replicas=target.doris.replicas;s.buckets=target.doris.buckets;s.secondaryIndexes=target.doris.secondaryIndexes;s.parquetBaseline=target.doris.parquetBaseline;return s;}
    boolean oracleHistoricalStart(){
        return "ORACLE".equals(effectiveSourceType())&&source.oracle!=null&&source.oracle.startCut!=null;
    }

    boolean oracleHistoricalMessageProfile(){
        return "ORACLE".equals(effectiveSourceType())&&source.oracle!=null
                &&source.oracle.archiveDictionaryStartScn==null&&historicalMessageTargets();
    }

    boolean postgresHistoricalStart(){
        return "POSTGRESQL".equals(effectiveSourceType())&&source.postgresql!=null&&source.postgresql.startLsn!=null;
    }

    boolean gaussDbHistoricalStart() {
        return GaussDbSnapshotSource.TYPE.equals(effectiveSourceType()) && source.gaussdbCdc != null;
    }

    boolean gaussDbPostgresHistoricalStart() {
        return gaussDbHistoricalStart() && (GaussDbCdcSource.centralizedB(source) || GaussDbCdcSource.coordinator(source));
    }

    boolean gaussDbFullAndIncremental() {
        return gaussDbPostgresHistoricalStart() && targets.stream()
                .allMatch(target -> target != null && target.effectiveSyncMode() == SyncMode.SNAPSHOT_AND_INCREMENTAL);
    }

    private boolean gaussDbPostgresTargets() {
        var mode = gaussDbFullAndIncremental() ? SyncMode.SNAPSHOT_AND_INCREMENTAL : SyncMode.INCREMENTAL_ONLY;
        return targets.stream().allMatch(target -> target != null && target.product == TargetProduct.POSTGRESQL
                && target.effectiveSyncMode() == mode && (mode != SyncMode.INCREMENTAL_ONLY || target.reuseBusinessStructure())
                && !target.postgresExistingForeignKeys && target.uniquePolicy == JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS);
    }

    boolean sqlServerHistoricalStart(){
        return "SQLSERVER".equals(effectiveSourceType())&&source.sqlserver!=null&&source.sqlserver.startLsn!=null;
    }

    private boolean historicalMessageTargets(){
        return targets.stream().allMatch(target->target!=null&&target.product!=null&&target.product.messaging()
                &&target.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY
                &&(target.messaging==null||!target.messaging.retainPublicationAttempts));
    }

    public String fingerprint(){return fingerprint(true);}

    public String fingerprintWithoutTableRoutes(){return fingerprint(false);}

    private String fingerprint(boolean includeTableRoutes){
        Map<String,Object> identity=new TreeMap<>();identity.put("version",PHYSICAL_IDENTITY_VERSION);identity.put("pipelineId",pipelineId);identity.put("sourceId",source.clusterId);identity.put("topology",source.topology);identity.put("jdbcOptions",source.jdbcOptions);identity.put("databases",new TreeSet<>(databases));
        if(!sourceTables.isEmpty()){
            var selectedTables=new TreeMap<String,Set<String>>();
            sourceTables.forEach((schema,names)->selectedTables.put(schema,new TreeSet<>(names)));
            identity.put("sourceTables",selectedTables);
        }
        if(Set.of("POSTGRESQL",OpenGaussCdcSource.TYPE,GaussDbSnapshotSource.TYPE).contains(effectiveSourceType())){
            identity.put("sourceType",effectiveSourceType());
            identity.put("sourceDatabase",source.database);
            identity.put("sourceUrl",source.postgresql.url);
            identity.put("publication",source.postgresql.publication);
            identity.put("slotPrefix",source.postgresql.slotPrefix);
            if(source.postgresql.failoverSlot)identity.put("failoverSlot",true);
            if(source.postgresql.captureSecondaryIndexes)identity.put("capturePostgresSecondaryIndexes",true);
            if(postgresHistoricalStart()){
                identity.put("postgresStartLsn",source.postgresql.startLsn);
                identity.put("postgresStartSlot",source.postgresql.startSlot);
                identity.put("postgresStartSystemId",source.postgresql.startSystemId);
                identity.put("postgresStartTimeline",source.postgresql.startTimeline);
            }
            if(gaussDbHistoricalStart()){
                identity.put("gaussDbCdc",source.gaussdbCdc);
                identity.put("gaussDbCdcKernel",source.expectedVersion);
            }
        }else if (PipelineFileSnapshots.selected(this)) {
            identity.put("sourceType", effectiveSourceType());
            identity.put("sourceConnectorProfile", SnapshotFiles.require(effectiveSourceType()).profile().id());
            identity.put("sourceUrl", source.jdbc.url);
        }else if(VendorJdbcSnapshotSource.supports(effectiveSourceType())||CatalogSnapshotSource.supports(effectiveSourceType())
                ||"HIVE".equals(effectiveSourceType())||MongoSnapshotSource.TYPE.equals(effectiveSourceType())||RedisKeyValueSource.TYPE.equals(effectiveSourceType())||HBaseSnapshotSource.TYPE.equals(effectiveSourceType())||OpenSearchSnapshotSource.TYPE.equals(effectiveSourceType())||QdrantSnapshotSource.TYPE.equals(effectiveSourceType())||ApacheAgeSnapshotSource.TYPE.equals(effectiveSourceType())||ParquetSnapshotSource.TYPE.equals(effectiveSourceType())){
            identity.put("sourceType", effectiveSourceType());
            identity.put("sourceDatabase", source.database);
            identity.put("sourceUrl", source.jdbc.url);
            if (perconaCaptures()) {
                identity.put("captureProtocol", "MYSQL_GTID");
                identity.put("captureServerId", source.serverId);
            }
        }else if(Db2SnapshotSource.TYPE.equals(effectiveSourceType())){
            identity.put("sourceType",Db2SnapshotSource.TYPE);
            identity.put("sourceDatabase",source.database);
            identity.put("sourceUrl",source.db2.url);
        }else if("ORACLE".equals(effectiveSourceType())){
            identity.put("sourceType","ORACLE");
            identity.put("sourceDatabase",source.database);
            identity.put("sourceRootUrl",source.oracle.root.url);
            identity.put("sourcePdbUrl",source.oracle.pdb.url);
            identity.put("sourceTables",new TreeSet<>(source.oracle.tables));
            if(oracleHistoricalStart()){
                identity.put("oracleStartCut",source.oracle.startCut);
                if(source.oracle.startScn!=null)identity.put("oracleStartScn",source.oracle.startScn);
            }
            if(source.oracle.allowVirtualNumericColumns)identity.put("oracleVirtualNumericColumns",true);
            if(source.oracle.archiveDictionaryStartScn!=null)identity.put("oracleArchiveDictionaryStartScn",source.oracle.archiveDictionaryStartScn);
        }
        if ("SQLSERVER".equals(effectiveSourceType())) {
            identity.put("sourceType", "SQLSERVER");
            identity.put("sourceDatabase", source.database);
            identity.put("sourceUrl", source.sqlserver.url);
            identity.put("sourceTables", new TreeSet<>(source.sqlserver.tables));
            identity.put("sourceFenceTable", source.sqlserver.fenceTable);
            if(sqlServerHistoricalStart()) {
                identity.put("sqlServerStartLsn",source.sqlserver.startLsn);
                identity.put("sqlServerStartDatabaseGuid",source.sqlserver.startDatabaseGuid);
            }
        }
        if ("KAFKA".equals(effectiveSourceType())) {
            identity.put("sourceType", "KAFKA");
            identity.put("sourceKafkaAddresses", new TreeSet<>(source.kafka.bootstrapServers));
            identity.put("sourceKafkaTopic", source.kafka.topic);
            identity.put("sourceKafkaGroup", source.kafka.groupId);
            identity.put("sourceKafkaStart", source.kafka.start);
        }
        if ("REDIS_STREAMS".equals(effectiveSourceType())) {
            identity.put("sourceType", "REDIS_STREAMS");
            identity.put("sourceRedisAddress", source.redisStreams.url);
            identity.put("sourceRedisStream", source.redisStreams.stream);
            identity.put("sourceRedisGroup", source.redisStreams.groupId);
            identity.put("sourceRedisStart", source.redisStreams.start);
        }
        if ("PULSAR".equals(effectiveSourceType())) {
            identity.put("sourceType", "PULSAR");
            identity.put("sourcePulsarAddress", source.pulsar.url);
            identity.put("sourcePulsarAdmin", source.pulsar.adminUrl);
            identity.put("sourcePulsarCluster", source.pulsar.cluster);
            identity.put("sourcePulsarTopic", source.pulsar.topic);
            identity.put("sourcePulsarSubscription", source.pulsar.subscription);
        }
        if ("NATS_JETSTREAM".equals(effectiveSourceType())) {
            identity.put("sourceType", "NATS_JETSTREAM");
            identity.put("sourceNatsAddress", source.natsJetStream.url);
            identity.put("sourceNatsEndpoints", new TreeSet<>(source.natsJetStream.endpoints));
            identity.put("sourceNatsStream", source.natsJetStream.stream);
            identity.put("sourceNatsDurable", source.natsJetStream.durable);
            identity.put("sourceNatsStart", source.natsJetStream.start);
        }
        if ("RABBITMQ_STREAM".equals(effectiveSourceType())) {
            identity.put("sourceType", "RABBITMQ_STREAM");
            identity.put("sourceRabbitStreamHost", source.rabbitStream.host);
            identity.put("sourceRabbitStreamPort", source.rabbitStream.port);
            if (source.rabbitStream.tls) identity.put("sourceRabbitStreamTls", true);
            if (!source.rabbitStream.additionalEndpoints.isEmpty())
                identity.put("sourceRabbitStreamAdditionalEndpoints", source.rabbitStream.additionalEndpoints);
            identity.put("sourceRabbitStreamVhost", source.rabbitStream.vhost);
            identity.put("sourceRabbitStreamName", source.rabbitStream.stream);
            if (source.rabbitStream.superStreamPartitions != 0)
                identity.put("sourceRabbitSuperStreamPartitions", source.rabbitStream.superStreamPartitions);
            identity.put("sourceRabbitStreamConsumer", source.rabbitStream.consumer);
        }
        if ("ACTIVEMQ_ARTEMIS".equals(effectiveSourceType())) {
            identity.put("sourceType", "ACTIVEMQ_ARTEMIS");
            identity.put("sourceArtemisAddress", source.artemis.url);
            identity.put("sourceArtemisQueue", source.artemis.queue);
            if (source.artemis.brokerName != null) identity.put("sourceArtemisBroker", source.artemis.brokerName);
        }
        if ("ACTIVEMQ_CLASSIC".equals(effectiveSourceType())) {
            identity.put("sourceType", "ACTIVEMQ_CLASSIC");
            identity.put("sourceClassicAddress", source.classic.url);
            identity.put("sourceClassicAdmin", source.classic.adminUrl);
            identity.put("sourceClassicBroker", source.classic.brokerName);
            identity.put("sourceClassicQueue", source.classic.queue);
        }
        if ("IBM_MQ".equals(effectiveSourceType())) {
            identity.put("sourceType", "IBM_MQ");
            identity.put("sourceIbmMq", Map.of("url", source.ibmMq.url, "queue", source.ibmMq.queue));
        }
        if ("EMQX".equals(effectiveSourceType())) {
            identity.put("sourceType", "EMQX");
            identity.put("sourceEmqx", Map.of("endpoint", EmqxMessagePublisher.address(source.emqx.url),
                    "topic", source.emqx.topic, "sessionExpirySeconds", source.emqx.sessionExpirySeconds));
        }
        if ("RABBITMQ_QUEUE".equals(effectiveSourceType())) {
            identity.put("sourceType", "RABBITMQ_QUEUE");
            identity.put("sourceRabbitQueueAmqp", source.rabbitQueue.url);
            identity.put("sourceRabbitQueueAdmin", source.rabbitQueue.adminUrl);
            identity.put("sourceRabbitQueueName", source.rabbitQueue.queue);
        }
        if ("ROCKETMQ".equals(effectiveSourceType())) {
            identity.put("sourceType", "ROCKETMQ");
            identity.put("sourceRocketNameserver", source.rocketmq.url);
            identity.put("sourceRocketEndpoints", new TreeSet<>(source.rocketmq.endpoints));
            identity.put("sourceRocketCluster", source.rocketmq.cluster);
            identity.put("sourceRocketBroker", source.rocketmq.broker);
            identity.put("sourceRocketTopic", source.rocketmq.topic);
            identity.put("sourceRocketGroup", source.rocketmq.groupId);
            identity.put("sourceRocketStart", source.rocketmq.start);
        }
        if(mysqlStartGtidSet!=null)identity.put("mysqlStartGtidSet",mysqlStartGtidSet);
        if(kafkaHistoryFromFirstSend)identity.put("kafkaHistoryFromFirstSend",true);
        Map<String,SyncMode> syncModes=new TreeMap<>();
        for(Target target:targets)if(target.effectiveSyncMode()!=SyncMode.SNAPSHOT_AND_INCREMENTAL)
            syncModes.put(target.id,target.effectiveSyncMode());
        if(!syncModes.isEmpty())identity.put("targetSyncModes",syncModes);
        var backupBaselines=new TreeMap<String,ClickHouseMaterializer.BackupBaseline>();
        for(Target target:targets)if(target.clickhouse!=null&&target.clickhouse.backupBaseline!=null)
            backupBaselines.put(target.id,target.clickhouse.backupBaseline);
        if(!backupBaselines.isEmpty())identity.put("clickHouseBackupBaselines",backupBaselines);
        var parquetBaselines=new TreeMap<String,DorisMaterializer.ParquetBaseline>();
        for(Target target:targets)if(target.doris!=null&&target.doris.parquetBaseline!=null)
            parquetBaselines.put(target.id,target.doris.parquetBaseline);
        if(!parquetBaselines.isEmpty())identity.put("dorisParquetBaselines",parquetBaselines);
        var hiveBaselines=new TreeMap<String,HiveMaterializer.HdfsBaseline>();
        for(Target target:targets)if(target.hive!=null&&target.hive.hdfsBaseline!=null)
            hiveBaselines.put(target.id,target.hive.hdfsBaseline);
        if(!hiveBaselines.isEmpty())identity.put("hiveHdfsBaselines",hiveBaselines);
        var gbaseExports=new TreeMap<String,Gbase8aMaterializer.ExportBaseline>();
        for(Target target:targets)if(target.gbase8a!=null&&target.gbase8a.exportBaseline!=null)
            gbaseExports.put(target.id,target.gbase8a.exportBaseline);
        if(!gbaseExports.isEmpty())identity.put("gbase8aExportBaselines",gbaseExports);
        var rabbitOrigins=new TreeMap<String,String>();
        for(Target target:targets)if(target.messaging!=null&&target.messaging.rabbitOfflineOrigin!=null)
            rabbitOrigins.put(target.id,target.messaging.rabbitOfflineOrigin);
        if(!rabbitOrigins.isEmpty())identity.put("rabbitOfflineOrigins",rabbitOrigins);
        var rabbitOwners=new TreeMap<String,String>();
        for(Target target:targets)if(target.messaging!=null&&target.messaging.rabbitOfflineOwnerNode!=null)
            rabbitOwners.put(target.id,target.messaging.rabbitOfflineOwnerNode);
        if(!rabbitOwners.isEmpty())identity.put("rabbitOfflineOwners",rabbitOwners);
        Map<String,Object> routes=new TreeMap<>();
        for(Target target:targets)if(!target.tableRoutes.isEmpty())
            routes.put(target.id,Map.of("explicitOnly",target.explicitTablesOnly,
                    "rules",target.tableRoutes.stream().sorted(Comparator.comparing(TableRouting.Rule::sourceDatabase)
                            .thenComparing(TableRouting.Rule::sourceTable)).toList()));
        if(includeTableRoutes&&!routes.isEmpty())identity.put("targetTableRoutes",routes);
        // Keep the recorded standalone Huawei receipt identity when reading a task created before the product merge.
        Map<String,Object> outputs=new TreeMap<>();for(Target t:targets){Map<String,Object> output=new TreeMap<>();output.put("product",t.providerProduct!=null?t.productId():t.product==TargetProduct.GAUSSDB?"GAUSSDB_DEVELOPER":t.product==TargetProduct.OPENGAUSS?TargetProduct.GAUSS:t.product);output.put("url",t.url);if(t.qdrant!=null)output.put("vectorDimensions",t.qdrant.dimensions);output.put("metadataSchema",t.metadataSchema);output.put("mappings",new TreeMap<>(t.mappings));output.put("uniquePolicy",t.uniquePolicy);if(t.postgresExistingForeignKeys)output.put("postgresExistingForeignKeys",true);if(t.product==TargetProduct.DM)output.put("storageProfile","DM_LOSSLESS_V1");if(t.product==TargetProduct.HIVE)output.put("materializationProfile","HIVE_ACID_HISTORY_V1");if(t.product==TargetProduct.GBASE_8A)output.put("materializationProfile","GBASE8A_HISTORY_V1");if(t.product==TargetProduct.DORIS&&!t.providedAnalytical()){output.put("materializationProfile","DORIS_MOW_SEQUENCE_V1");output.put("secondaryIndexes",t.doris.secondaryIndexes);output.put("replicas",t.doris.replicas);output.put("buckets",t.doris.buckets);}if(t.product==TargetProduct.CLICKHOUSE&&!t.providedAnalytical()){int keeperReplicas=t.clickhouse==null?0:t.clickhouse.keeperReplicas;output.put("materializationProfile",keeperReplicas==0?"CLICKHOUSE_REPLACING_V1":"CLICKHOUSE_KEEPER_REPLACING_V1");if(keeperReplicas>0)output.put("keeperReplicas",keeperReplicas);if(t.clickhouse!=null&&t.clickhouse.secondaryIndexes==ClickHouseIndexPlan.Mode.DATA_SKIPPING)output.put("secondaryIndexes","DATA_SKIPPING_V1");}if(t.product!=null&&t.product.messaging()){Map<String,Object> messaging=new TreeMap<>();messaging.put("stream",t.messaging.stream);if(t.messaging.superStreamPartitions!=0)messaging.put("superStreamPartitions",t.messaging.superStreamPartitions);messaging.put("queueType",t.messaging.queueType);if(t.messaging.retainPublicationAttempts)messaging.put("retainPublicationAttempts",true);if(t.messaging.rabbitReceiptStream)messaging.put("rabbitReceiptStream","RABBIT_STREAM_V1");if(t.product==TargetProduct.EMQX)messaging.put("topic",t.messaging.topic);if(t.product==TargetProduct.KAFKA){messaging.put("topic",t.messaging.topic);if(t.messaging.physicalTopic!=null)messaging.put("physicalTopic",t.messaging.physicalTopic);}if(t.product==TargetProduct.REDIS_STREAMS||t.product==TargetProduct.PULSAR)messaging.put("replicas",t.messaging.replicas);if(t.product==TargetProduct.PULSAR){messaging.put("topic",t.messaging.topic);messaging.put("cluster",t.messaging.cluster);if(t.messaging.pulsarDedicatedTopic)messaging.put("dedicatedTopic",true);}if(t.product==TargetProduct.ROCKETMQ){messaging.put("topicPrefix",t.messaging.topic);messaging.put("cluster",t.messaging.cluster);messaging.put("broker",t.messaging.broker);messaging.put("minimumRetentionHours",t.messaging.minimumRetentionHours);if(t.messaging.rocketmqControllerEndpoints!=null)messaging.put("replicationProfile","ROCKETMQ_CONTROLLER_SYNC_V1");}if(t.product==TargetProduct.ACTIVEMQ_CLASSIC){messaging.put("queuePrefix",t.messaging.stream);messaging.put("broker",t.messaging.broker);messaging.put("profile","CLASSIC_LOCAL_TX_V1");}if(t.product==TargetProduct.ACTIVEMQ_ARTEMIS){messaging.put("broker",t.messaging.broker==null||t.messaging.broker.isEmpty()?null:t.messaging.broker);messaging.put("replicas",t.messaging.replicas);}output.put("messaging",messaging);}if(t.product==TargetProduct.PROVIDED_MESSAGE){var entry=MessageConnectors.require(t.productId());output.put("connectorProfile",entry.profile().profile());output.put("connectorOptions",MessageConnectors.identityOptions(entry,t.normalizedConnectorOptions(entry)));}if(t.providedJdbc()){
            var policy=t.jdbcPolicy();
            output.put("connectorProfile",policy.entry().profile().id());
            var options=new TreeMap<>(policy.options());
            policy.entry().profile().options().stream().filter(option->!option.physicalIdentity())
                    .forEach(option->options.remove(option.key()));
            output.put("connectorOptions",options);
        }else if(t.providedFile()){
            output.put("connectorProfile", SnapshotFiles.require(t.productId()).profile().id());
        }else if(t.providedAnalytical()){
            var entry=AnalyticalTargets.require(t.productId());
            output.put("connectorProfile",entry.profile().id());
            var options=new TreeMap<>(t.analyticalOptions(entry));
            entry.profile().options().stream().filter(option->!option.physicalIdentity())
                    .forEach(option->options.remove(option.key()));
            output.put("connectorOptions",options);
        }outputs.put(t.id,output);}identity.put("targets",outputs);return Codec.sha256(Codec.encode(identity));
    }
    public List<String> subscribers(){List<String> ids=new ArrayList<>();for(Target target:targets)ids.add(target.id);return ids;}
    public boolean onlySnapshots() {
        return targets.stream().allMatch(target -> target != null && target.effectiveSyncMode() == SyncMode.SNAPSHOT_ONLY);
    }
    public Path localDirectory(){return localPath();}
    public void prepareLocalDirectory()throws Exception{if("LOCAL".equals(journal.mode)){Path directory=localPath();if(Files.isSymbolicLink(directory))throw new IllegalArgumentException("LOCAL_JOURNAL_SYMLINK");Files.createDirectories(directory);try{Files.setPosixFilePermissions(directory,java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));}catch(UnsupportedOperationException ignored){/* platform ACLs apply */}}}
    public JdbcJournal.Settings existingJournalSettings(){JdbcJournal.Settings s=journalSettings();if("LOCAL".equals(journal.mode)){if(!Files.isRegularFile(localPath().resolve("rivomesh.mv.db")))throw new IllegalStateException("JOURNAL_NOT_INITIALIZED");s.url+=";IFEXISTS=TRUE";}return s;}
}
