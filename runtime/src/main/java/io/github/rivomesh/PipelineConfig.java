package io.github.rivomesh;

import io.github.rivomesh.api.EmbeddedStorage;
import io.github.rivomesh.api.EmbeddedStorage.FileMode;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.cdc.*;
import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.AnalyticalOperations;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.HistoricalStartProvider;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.NativeSnapshotProvider;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** The first-release pipeline task format. */
@com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
public final class PipelineConfig {
    public static final int FORMAT_VERSION = 1;
    // Physical state identity has an independent version from the task file.
    private static final int PHYSICAL_IDENTITY_VERSION = 3;
    public int formatVersion=FORMAT_VERSION;
    public String pipelineId,nodeId="rivomesh-node";
    private final Map<String,String> flatHistoricalOptions = new TreeMap<>();
    private final Map<String,String> schemaPolicies = new TreeMap<>();

    @com.fasterxml.jackson.annotation.JsonAnySetter
    void readFlatHistoricalOption(String property, String value) throws com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException {
        if (SourceSchemaPolicies.find(property) != null) {
            if (value != null) schemaPolicies.put(property, SourceSchemaPolicies.normalize(property, value));
            return;
        }
        if (HistoricalStarts.flatOption(property) == null)
            throw new com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException(null,
                    "Unrecognized field \"" + property + "\"", com.fasterxml.jackson.core.JsonLocation.NA,
                    PipelineConfig.class, property, null);
        if (value != null) flatHistoricalOptions.put(property, value);
    }

    @com.fasterxml.jackson.annotation.JsonAnyGetter
    Map<String,String> writeFlatHistoricalOptions() {
        var options = new TreeMap<>(flatHistoricalOptions);
        options.putAll(schemaPolicies);
        return Collections.unmodifiableMap(options);
    }

    public boolean hasFlatHistoricalStart() {
        return !flatHistoricalOptions.isEmpty();
    }

    record FlatHistoricalStart(HistoricalStartProvider.FlatOption provider, String value) {}

    FlatHistoricalStart flatHistoricalStart() {
        return flatHistoricalOptions.entrySet().stream()
                .map(entry -> new FlatHistoricalStart(HistoricalStarts.flatOption(entry.getKey()), entry.getValue()))
                .findFirst().orElse(null);
    }
    public Config.Source source=new Config.Source();
    public List<String> databases=new ArrayList<>();
    public Map<String,List<String>> sourceTables=new TreeMap<>();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public io.github.rivomesh.cdc.routing.DatasetRouting datasetRouting;
    /** Additional sources resolved from pinned, same-product connection references by the controller. */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    public List<Config.Source> datasetReaders = List.of();
    public List<Target> targets=new ArrayList<>();
    /** Absent on legacy pipelines, including named native type profiles. */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public FidelityPlan.Reference fidelityPlan;
    /** Provenance of the connection revisions materialized by the controller at task creation. */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public com.fasterxml.jackson.databind.node.ObjectNode connectionBindings;

    public String schemaPolicy(String property) {
        return schemaPolicies.get(property);
    }

    public Storage journal=new Storage();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
    public boolean publicationHistoryFromFirstSend;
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
        @com.fasterxml.jackson.annotation.JsonIgnore
        public TargetProduct product = TargetProduct.fromName(JournalStores.defaultProduct());
        private String providerProduct;
        public long maxBytes=1024L*1024*1024;

        @com.fasterxml.jackson.annotation.JsonGetter("product")
        public String productId() { return providerProduct != null ? providerProduct : product == null ? null : product.wireId(); }

        @com.fasterxml.jackson.annotation.JsonSetter("product")
        public void setProductId(String value) {
            if (value != null && (!MessageConnectors.productId(value) || TargetProduct.PROVIDED_JDBC.name().equals(value)))
                throw new IllegalArgumentException("JOURNAL_PRODUCT_INVALID");
            product = legacyJournalProduct(value);
            providerProduct = product == null || product.genericJdbcProduct() ? value : null;
        }

        private boolean providedProduct() { return product == null && providerProduct != null; }
    }
    public enum SyncMode { SNAPSHOT_AND_INCREMENTAL, SNAPSHOT_ONLY, INCREMENTAL_ONLY }
    public enum BusinessStructurePolicy { CREATE_IF_MISSING, USE_EXISTING }

    @com.fasterxml.jackson.databind.annotation.JsonNaming(LegacyJdbcOperations.PropertyNames.class)
    public static final class Target {
        private final Map<String, Integer> legacyNativeOptions = new TreeMap<>();
        private final Map<String, JsonNode> legacyAnalyticalGroups = new TreeMap<>();

        public JsonNode legacyAnalyticalGroup(String group) {
            return legacyAnalyticalGroups.get(group);
        }

        public void setLegacyAnalyticalGroup(String group, JsonNode value) {
            if (AnalyticalTargetV1.group(group) == null)
                throw new IllegalArgumentException("TARGET_OPTION_UNKNOWN");
            if (value == null || value.isNull()) legacyAnalyticalGroups.remove(group);
            else legacyAnalyticalGroups.put(group, value.deepCopy());
        }

        private void validateLegacyAnalyticalGroups(boolean baselines) {
            for (var entry : legacyAnalyticalGroups.entrySet()) {
                var profile = AnalyticalTargetV1.group(entry.getKey());
                if (profile.product().equals(productId())) continue;
                if (!baselines) throw new IllegalArgumentException(profile.wrongProductCode());
                if (entry.getValue().hasNonNull(profile.baselineField()))
                    throw new IllegalArgumentException(profile.wrongBaselineCode());
            }
        }


        private final Map<String, JdbcTargetOptionsV1.Options> legacyJdbcOptions = new TreeMap<>();

        @com.fasterxml.jackson.annotation.JsonAnySetter
        public void setLegacyNativeOption(String group, JsonNode value) {
            if (JdbcTargetOptionsV1.profile(group) != null) {
                if (value.isNull()) legacyJdbcOptions.remove(group);
                else legacyJdbcOptions.put(group, JdbcTargetOptionsV1.read(value));
                return;
            }
            if (AnalyticalTargetV1.group(group) != null) {
                setLegacyAnalyticalGroup(group, value);
                return;
            }
            var option = NativeSnapshotV1.option(group);
            if (option == null) throw new IllegalArgumentException("TARGET_OPTION_UNKNOWN");
            if (!value.isNull()) legacyNativeOptions.put(group, option.read(value));
        }

        @com.fasterxml.jackson.annotation.JsonAnyGetter
        public Map<String, JsonNode> legacyNativeOptions() {
            Map<String, JsonNode> values = new TreeMap<>(legacyAnalyticalGroups);
            legacyNativeOptions.forEach((group, value) -> values.put(group, NativeSnapshotV1.option(group).write(value)));
            legacyJdbcOptions.forEach((group, value) -> values.put(group, JdbcTargetOptionsV1.write(value)));
            return values;
        }

        private void validateLegacyNativeOptions() {
            var legacy = NativeSnapshotV1.product(productId());
            for (var group : legacyNativeOptions.keySet()) {
                var option = NativeSnapshotV1.option(group);
                if (legacy == null || !option.equals(legacy.option()))
                    throw new IllegalArgumentException(option.wrongProductCode());
            }
        }
        public String id,url,username,password,metadataSchema=JdbcSink.DEFAULT_METADATA_NAMESPACE;
        @com.fasterxml.jackson.annotation.JsonIgnore
        public TargetProduct product;
        private String providerProduct;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public JsonNode connectorOptions;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String connectorKind;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean preserveNativeTypes;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String nativeTypeProfile;

        public String typeProfile(String source, boolean negotiated) {
            if (!negotiated || nativeTypeProfile != null || preserveNativeTypes) return nativeTypeProfile;
            var pairing = JdbcTargetPairings.find(source,productId());
            return pairing instanceof io.github.rivomesh.api.JdbcTargetPairing.NativePlan plan ? plan.fidelityProfile() : null;
        }

        public StatefulTargetProvider.Settings statefulSettings(String generation, String fingerprint) {
            return new StatefulTargetProvider.Settings(new StatefulTargetProvider.Login(url, username, password),
                    id, generation, fingerprint, metadataSchema, mappings == null ? Map.of() : mappings);
        }

        @com.fasterxml.jackson.annotation.JsonGetter("product")
        public String productId() { return providerProduct != null ? providerProduct : product == null ? null : product.wireId(); }

        @com.fasterxml.jackson.annotation.JsonSetter("product")
        public void setProductId(String value) {
            providerProduct = null;
            product = null;
            if (value == null) return;
            if (!MessageConnectors.productId(value) || "PROVIDED_MESSAGE".equals(value) || "PROVIDED_FILE".equals(value) || "PROVIDED_NATIVE".equals(value) || "PROVIDED_STATEFUL".equals(value)
                    || "PROVIDED_LEGACY_MESSAGE".equals(value) || "PROVIDED_CATALOG".equals(value)
                    || "PROVIDED_ANALYTICAL".equals(value) || "PROVIDED_JDBC".equals(value) || TargetProduct.legacyFamilyEngineName(value))
                throw new IllegalArgumentException("TARGET_PRODUCT_INVALID");
            if (AnalyticalTargets.known(value)) {
                product = TargetProduct.PROVIDED_ANALYTICAL;
                providerProduct = value;
                return;
            }
            try {
                product = TargetProduct.fromName(value);
                if (product.genericJdbcProduct()) providerProduct = value;
            }
            catch (IllegalArgumentException unknown) {
                providerProduct = value;
                if (CatalogSnapshots.hasCatalogTargetProfile(value)) {
                    product = TargetProduct.PROVIDED_CATALOG;
                    return;
                }
                var jdbc = JdbcTargets.find(value);
                product = jdbc != null ? jdbc.engine()
                        : SnapshotFiles.supports(value) ? TargetProduct.PROVIDED_FILE
                        : StatefulTargets.supports(value) ? TargetProduct.PROVIDED_STATEFUL
                        : NativeSnapshots.supports(value) ? TargetProduct.PROVIDED_NATIVE
                        : BrokerMessageBindings.target(value) || MessageConnectorV1.destination(value) != null
                            ? TargetProduct.PROVIDED_LEGACY_MESSAGE
                        : TargetProduct.PROVIDED_MESSAGE;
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

        public boolean providedNative() { return product != null && product.nativeSnapshot(); }

        public NativeSnapshotProvider.SinkSettings nativeSettings(String fingerprint) {
            var options = optionFields("NATIVE_SNAPSHOT");
            legacyNativeOptions.forEach((group, value) -> options.put(NativeSnapshotV1.option(group).key(), value.toString()));
            return new NativeSnapshotProvider.SinkSettings(NativeSnapshots.login(url, username, password), id, fingerprint,
                    metadataSchema, mappings == null ? Map.of() : mappings, options, effectiveSyncMode()==SyncMode.SNAPSHOT_AND_INCREMENTAL);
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
            if (!JdbcTargets.legacy(productId()) && !providedJdbc()) return null;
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
                    || legacyAnalytical(this) && AnalyticalTargets.operations(productId())
                            .legacyPublicationStart(legacyAnalyticalOptions(this)));
        }
        public boolean physicalMessageTarget() { return BrokerMessageBindings.physicalTopic(productId()); }

        public boolean fixedMessageAppend() {
            var profile = BrokerMessageBindings.physicalTopicProfile(productId());
            return profile != null && profile.append(this);
        }
        public JdbcSink.UniquePolicy uniquePolicy=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean existingForeignKeys;
        public Map<String,String> mappings=new TreeMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
        public List<TableRouting.Rule> tableRoutes=new ArrayList<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean explicitTablesOnly;
        public TableRouting routing(){return new TableRouting(mappings,tableRoutes,explicitTablesOnly,product,metadataSchema,productId());}
        public boolean includes(TableSchema table){return explicitTablesOnly?routing().includes(table):mappings.containsKey(table.database);}
        public Messaging messaging;

        private void validateLegacyJdbcOptions() {
            for (String group : legacyJdbcOptions.keySet()) {
                var profile = JdbcTargetOptionsV1.profile(group);
                if (!profile.product().equals(productId())) throw new IllegalArgumentException(profile.wrongProductCode());
            }
            String group = JdbcTargetOptionsV1.group(productId());
            if (group != null) legacyJdbcOptions.putIfAbsent(group, new JdbcTargetOptionsV1.Options(false));
        }

        public boolean acknowledgesTextConversions() {
            String group = JdbcTargetOptionsV1.group(productId());
            var options = group == null ? null : legacyJdbcOptions.get(group);
            return options != null && options.acknowledgeTextConversions();
        }
    }
    public static final class Messaging {
        private final Map<String, JsonNode> legacyOptions = new LinkedHashMap<>();

        public JsonNode legacyBrokerOption(String field) {
            return legacyOptions.containsKey(field) ? legacyOptions.get(field) : BrokerOptionsV1.targetDefault(field);
        }

        @com.fasterxml.jackson.annotation.JsonAnyGetter
        public Map<String, JsonNode> legacyBrokerDocument() {
            return BrokerOptionsV1.targetDocument(legacyOptions);
        }

        @com.fasterxml.jackson.annotation.JsonAnySetter
        public void setLegacyBrokerOption(String field, JsonNode value) {
            if (!BrokerOptionsV1.targetOption(field)) throw new IllegalArgumentException("CONNECTOR_OPTION_UNKNOWN");
            try {
                legacyOptions.put(field, BrokerOptionsV1.readTargetOption(field, value));
            } catch (java.io.IOException invalid) {
                throw new IllegalArgumentException("CONNECTOR_OPTION_INVALID", invalid);
            }
        }

        public List<String> endpoints=new ArrayList<>();
        public int connectTimeoutMillis=5000,requestTimeoutMillis=10000,maxMessageBytes=1024*1024,replicas=1,minimumRetentionHours=87600;
        public boolean autoCreate=true;
        public String stream,token,topic,adminUrl,cluster,broker,securityProtocol="PLAINTEXT",saslMechanism="PLAIN";
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String tlsTrustCertsFilePath;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String listenerName;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public MessageNotice recoveryNotice;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public PublicationOwnership.Topic physicalTopic;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean gapNotice;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean routeByKey;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean retainPublicationAttempts;
    }
    public static final class MessageNotice {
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
        return load(file, null);
    }

    static PipelineConfig load(Path file, String publicationGrant) throws Exception {
        byte[] document = Files.readAllBytes(file);
        String yaml = new String(document, StandardCharsets.UTF_8);
        io.github.rivomesh.platform.WorkerJdbcTrust.install(document, yaml().readTree(yaml));
        var config = parse(yaml, file.toAbsolutePath().getParent());
        if (publicationGrant != null)
            config.publicationOwnershipGrant = PublicationReceiptProtocol.require().decodeGrant(publicationGrant, config.pipelineId, document);
        return config;
    }
    public static PipelineConfig parse(String value,Path directory)throws Exception{
        return parse(value,directory,System::getenv);
    }
    public static PipelineConfig parse(String value, Path directory, java.util.function.Function<String,String> environment) throws Exception {
        ObjectMapper mapper=yaml();
        JsonNode document=mapper.readTree(value);
        requireCurrentFormat(document);
        io.github.rivomesh.platform.WorkerJdbcTrust.validateTask(document);
        LegacySourceOptionGroups.validateDocument(document.path("source"));
        PipelineConfig c;
        try {
            c = mapper.treeToValue(document, PipelineConfig.class);
        } catch (JsonMappingException invalid) {
            // Jackson wraps exceptions raised by an any-setter.
            if (invalid.getCause() instanceof com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException unknown)
                throw unknown;
            throw invalid;
        }
        c.base=directory.toAbsolutePath().normalize();
        if (c.source != null) {
            c.source.environment(environment);
            c.source.password = Config.env(c.source.password, environment);
        }
        if (c.datasetReaders == null) throw new IllegalArgumentException("ROUTE_SOURCE_GROUP_REQUIRED");
        for (var reader : c.datasetReaders) {
            reader.environment(environment);
            reader.password = Config.env(reader.password, environment);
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
                ||!JournalStores.supportsWriterAssignment(storage.productId())||storage.username==null||storage.username.isBlank())
            throw new IllegalArgumentException("HANDOFF_SPLIT_PROFILE_INVALID");
        if (storage.providedProduct()) JournalStores.requireExternalConnection(storage.productId());
        storage.password=Config.env(storage.password,environment);
        return storage;
    }

    public static String driver(TargetProduct product) {
        var legacyWriter = JdbcTargets.legacyWriter(product);
        if (legacyWriter != null) return legacyWriter.driver();
        if (product == TargetProduct.PROVIDED_JDBC || product == TargetProduct.PG_MPP) return JdbcUrlProtocols.legacyDefault().driver();
        String id = product == null ? null : product.wireId();
        var analytical = io.github.rivomesh.cdc.AnalyticalConnectionV1.find(id);
        if (analytical != null && analytical.driver() != null) return analytical.driver();
        if (product != null && product.legacyDriver() != null) return product.legacyDriver();
        var vendor = JdbcVendorProfiles.find(id);
        if (vendor != null) return vendor.driver();
        if (id != null && JdbcVendorProfiles.legacy(id)) return JdbcVendorProfiles.require(id).driver();
        throw new IllegalArgumentException("PRODUCT_NOT_ENABLED");
    }

    public static String targetDriver(Target target) {
        if (target.product == TargetProduct.PROVIDED_JDBC)
            return JdbcTargets.require(target.productId()).jdbcDriver();
        return driver(target.product, target.productId());
    }

    public static String driver(TargetProduct engine, String product) {
        if (engine != null && engine.legacyJdbc()) return JdbcVendorProfiles.require(product).driver();
        return driver(engine);
    }

    private static void id(String value){if(value==null||!value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))throw new IllegalArgumentException("PIPELINE_ID_INVALID");}
    static void url(TargetProduct product,String url){
        url(product, product == null ? null : product.wireId(), url);
    }

    private static void url(TargetProduct product, String productId, String url) {
        if (StatefulTargets.supports(productId)) {
            StatefulTargets.require(productId).validateEndpoint(url);
            return;
        }
        var vendor = product != null && product.legacyJdbc()
                ? JdbcVendorProfiles.require(productId) : JdbcVendorProfiles.find(productId);
        if (vendor != null) {
            String nativeUrl = io.github.rivomesh.platform.WorkerJdbcTrust.nativeEndpoint(productId, url);
            if (!vendor.validEndpoint(nativeUrl)) throw new IllegalArgumentException("TARGET_URL_INVALID");
            return;
        }
        driver(product);
        var analytical = io.github.rivomesh.cdc.AnalyticalConnectionV1.find(product.wireId());
        var legacyWriter = JdbcTargets.legacyWriter(product);
        String prefix = analytical != null ? analytical.endpointPrefix()
                : legacyWriter != null ? legacyWriter.endpointPrefix() : JdbcUrlProtocols.legacyDefault().prefix();
        if (url == null || !url.startsWith(prefix)) throw new IllegalArgumentException("TARGET_URL_INVALID");
    }
    public static boolean externalJournalProduct(TargetProduct product) {
        String id = product == null ? null : product.wireId();
        return product != null && product.catalogWriter()
                || JournalStores.hasProfile(id) || JournalStores.hasSqlDialect(id) || product != null && product.nativeCompatibilityCatalog()
                || product != null && product.mppCatalog();
    }
    public static boolean externalJournalProduct(String productId) {
        if (!MessageConnectors.productId(productId) || TargetProduct.PROVIDED_JDBC.name().equals(productId)) return false;
        var legacy = legacyJournalProduct(productId);
        return legacy != null && legacy.legacyJdbc() ? JournalStores.hasProfile(productId) || JournalStores.hasSqlDialect(productId)
                : legacy == null ? JournalStores.supportsExternalConnection(productId) : externalJournalProduct(legacy);
    }

    private static TargetProduct legacyJournalProduct(String productId) {
        if (productId == null) return null;
        try {
            return TargetProduct.fromName(productId);
        } catch (IllegalArgumentException unknownProduct) {
            return null;
        }
    }

    public DatabaseSourceProvider.LegacyFlat.CompatibleCapture compatibleCapture() {
        return onlySnapshots() ? null : DatabaseSources.compatibleCapture(effectiveSourceType());
    }

    public Config.Source compatibleCaptureSource(DatabaseSourceProvider.LegacyFlat.CompatibleCapture capture) {
        var projection = capture.project(Model.JSON.valueToTree(source));
        var flat = Model.JSON.convertValue(projection, Config.Source.class);
        PipelineSources.validateFlat(capture.providerProduct(), flat, maxTransactionRows);
        return flat;
    }

    public boolean supportsRetainedTransactionReview() {
        var provider = DatabaseSources.find(effectiveSourceType());
        return provider != null && provider.supportsRetainedTransactionReview();
    }

    public boolean supportsIncompleteTopologyApproval() {
        var capture = historicalCapture();
        return capture != null && capture.incompleteTopologyApproval() && !onlySnapshots();
    }

    boolean supportsLocalCheckpointRepair() {
        var capture = historicalCapture();
        return capture != null && capture.checkpointRepair();
    }

    public boolean supportsLegacyTask(LegacyTaskFeature feature) {
        return DatabaseSources.supportsLegacyTask(effectiveSourceType(), feature);
    }

    /** Legacy coordinator snapshots bind their ordered outbox directly, without a service factory. */
    public boolean coordinatedOutbox() {
        return VendorJdbcSnapshotSource.supports(effectiveSourceType())
                && "TRANSACTIONAL_OUTBOX".equals(source.captureRouteId);
    }

    public String effectiveSourceType(){
        return source == null || source.type == null ? DatabaseSources.defaultV1Product() : source.type;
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
        boolean configuredDatabaseSource = DatabaseSourceV1.ownsOptions(effectiveSourceType())
                && !DatabaseSourceV1.legacyTargetAdmission(effectiveSourceType());
        if(sourceTables==null)throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
        if(!sourceTables.isEmpty()){
            boolean supported = DatabaseSourceV1.configuredSource(effectiveSourceType())
                    || supportsLegacyTask(LegacyTaskFeature.EXPLICIT_TABLES)
                    || StatefulTargets.supports(effectiveSourceType())
                    || DatabaseSourceProvider.KIND.equals(source.connectorKind)
                    || DatabaseSources.usesNativeSettings(effectiveSourceType()) || AnalyticalTargets.legacy(effectiveSourceType())
                    || PipelineNativeSnapshots.selected(this)
                    || VendorJdbcSnapshotSource.supports(effectiveSourceType())
                    || CatalogSnapshotSource.supports(effectiveSourceType())
                    || CatalogSnapshotSource.selected(this)
                    || PipelineFileSnapshots.selected(this);
            var objects = DatabaseSources.objectScope(effectiveSourceType());
            if (!supported || objects != null && !objects.explicitTables() || !sourceTables.keySet().equals(db))
                throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
            for(List<String> names:sourceTables.values())
                if(names==null||names.isEmpty()||names.stream().anyMatch(name->name==null||name.isBlank()||name.indexOf(0)>=0)
                        ||new HashSet<>(names).size()!=names.size())
                    throw new IllegalArgumentException("SOURCE_TABLE_SELECTION_INVALID");
        }
        PipelineSources.validate(this);
        if (!datasetReaders.isEmpty()) PipelineSources.validateDatasetReaders(this);
        for (String property : schemaPolicies.keySet()) {
            var policy = SourceSchemaPolicies.find(property);
            if (!policy.source().equals(effectiveSourceType()) || policy.requiresHistorical() && historicalCapture() == null)
                throw new IllegalArgumentException(policy.unsupportedCode());
        }
        flatHistoricalOptions.replaceAll((property, value) -> {
            var option = HistoricalStarts.flatOption(property);
            if (!option.sourceType().equals(effectiveSourceType()))
                throw new IllegalArgumentException(option.unsupportedProfileCode());
            return option.normalize(value, source.topology, source.expectedVersion, historicalMessageTargets());
        });
        if (configuredSourceHistoricalStart()) {
            var profile = DatabaseSourceV1.find(effectiveSourceType());
            if (!historicalMessageTargets() || !profile.historicalSettingsAllowed(source))
                throw new IllegalArgumentException(profile.historicalTargetMismatchCode());
            HistoricalStarts.require(effectiveSourceType());
        }
        var historicalCapture = historicalCapture();
        if (historicalCapture != null) {
            for (Target target : targets)
                if (target != null && JdbcTargets.legacy(target.productId())) JdbcTargets.require(target.productId());
            if (jdbcHistoricalStart(historicalCapture)) {
                if (!historicalJdbcTargets(historicalCapture))
                    throw new IllegalArgumentException(historicalCapture.jdbcRequiredCode());
            } else if (!historicalMessageTargets()) {
                throw new IllegalArgumentException(historicalCapture.messageRequiredCode());
            }
        }
        Set<String> ids=new HashSet<>(),destinations=new HashSet<>(),mapped=new TreeSet<>();
        Set<String> routedNamespaces=new HashSet<>(),targetMetadata=new HashSet<>();
        var messageRecoveryTopology = new MessageNoticePlanning.ConfigurationTopology(this);
        boolean includesProvidedJdbc = targets.stream().anyMatch(target -> target != null && target.providedJdbc());
        for(Target t:targets){
            if(t==null)throw new IllegalArgumentException("TARGET_REQUIRED");id(t.id);if(!ids.add(t.id))throw new IllegalArgumentException("DUPLICATE_TARGET_ID");
            if (JdbcTargets.legacy(t.productId())) JdbcTargets.require(t.productId());
            if (t.product == TargetProduct.PROVIDED_LEGACY_MESSAGE || BrokerMessageBindings.target(t.productId()))
                MessageConnectors.require(t.productId());
            if (t.connectorKind != null && !Set.of("JDBC", "ANALYTICAL", SnapshotFileProvider.KIND,
                    NativeSnapshotProvider.KIND, StatefulTargetProvider.KIND, CatalogSnapshotProvider.KIND).contains(t.connectorKind))
                throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
            if (CatalogSnapshotProvider.KIND.equals(t.connectorKind)
                    && (t.product != TargetProduct.PROVIDED_CATALOG || !CatalogSnapshots.external(t.productId()))) {
                if (t.product == TargetProduct.PROVIDED_MESSAGE && MessageConnectors.find(t.productId()) == null)
                    throw new IllegalStateException("CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED");
                throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
            }
            if (StatefulTargetProvider.KIND.equals(t.connectorKind)) {
                if (t.product == TargetProduct.PROVIDED_MESSAGE && MessageConnectors.find(t.productId()) == null)
                    StatefulTargets.require(t.productId());
                if (!StatefulTargets.external(t.productId()))
                    throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
            }
            if (t.providedNative()) {
                if (NativeSnapshots.legacy(t.productId()) && t.connectorOptions != null)
                    throw new IllegalArgumentException("MESSAGE_CONNECTOR_OPTIONS_ON_LEGACY_TARGET");
                PipelineNativeSnapshots.validateTarget(this, t);
            } else if (NativeSnapshotProvider.KIND.equals(t.connectorKind)) {
                if (t.product != TargetProduct.PROVIDED_MESSAGE || MessageConnectors.find(t.productId()) != null)
                    throw new IllegalArgumentException("TARGET_CONNECTOR_KIND_INVALID");
                throw new IllegalArgumentException("NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED");
            } else if (t.providedFile())
                PipelineFileSnapshots.validateTarget(this, t);
            else if (SnapshotFileProvider.KIND.equals(t.connectorKind) && !SnapshotFiles.legacy(t.productId())) {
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
            var taskScope = TaskScopes.target(this, t);
            JdbcTargets.validateLegacyTask(taskScope, configuredDatabaseSource);
            var sqlTarget = JdbcVendorProfiles.sqlTarget(t.productId());
            if (sqlTarget != null) sqlTarget.validateTask(taskScope, configuredDatabaseSource);
            if (t.product.mppCatalog() && (t.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                    || t.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS
                    || (!configuredDatabaseSource && !(coordinatedOutbox() && effectiveSourceType().equals(t.productId())))))
                throw new IllegalArgumentException("MPP_TARGET_PROFILE_UNSUPPORTED");
            if (t.product.mppCatalog()) AnalyticalJdbcProfile.mpp(t.productId());
            t.validateLegacyNativeOptions();
            if (CatalogSnapshots.hasCatalogTargetProfile(t.productId())) {
                var snapshotProvider = CatalogSnapshots.target(t.productId());
                snapshotProvider.validateTask(TaskScopes.target(this, t));
                CatalogSnapshots.validateEndpoint(t.productId(), t.url);
                snapshotProvider.validateNamespace(t.metadataSchema);
                if (t.mappings != null) t.mappings.values().forEach(snapshotProvider::validateNamespace);
                if (CatalogSnapshots.external(t.productId())) t.connectorKind = CatalogSnapshotProvider.KIND;
            }
            if (StatefulTargets.supports(t.productId())) {
                var provider = StatefulTargets.require(t.productId());
                provider.validateTask(TaskScopes.target(this, t));
                provider.validateEndpoint(t.url);
                provider.validateSettings(t.statefulSettings(null, null), chunkSize);
                if (StatefulTargets.external(t.productId())) t.connectorKind = StatefulTargetProvider.KIND;
            }
            BrokerMessageBindings.validateTargetSource(t.productId(), effectiveSourceType(), configuredDatabaseSource);
            if (t.reuseBusinessStructure() && (!JdbcTargets.supportsExistingStructure(t.productId())
                    && !JdbcTargets.legacyExistingStructure(t.product, t.productId())
                    || t.tableRoutes != null && t.tableRoutes.stream().anyMatch(route -> route != null && route.sharded())))
                throw new IllegalArgumentException("TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED");
            if(t.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY){
                boolean messageStart=t.product!=null&&t.product.messaging()
                        &&(t.messaging==null||!t.messaging.retainPublicationAttempts);
                boolean existingDatabase=(JdbcTargets.supportsRecovery(t.productId(), JdbcTargetProvider.RecoveryCapability.VERIFIED_BASELINE)
                        && (jdbcHistoricalStart(historicalCapture)||compatibleCapture()!=null||configuredDatabaseSource||supportsLegacyTask(LegacyTaskFeature.DEFAULT_TARGET_PAIRING)||BrokerMessageBindings.source(effectiveSourceType())||MessageConnectorV1.source(effectiveSourceType())!=null
                        || MessageSourceTasks.usesProviderSettings(source, effectiveSourceType()))
                        ||JdbcTargets.legacyVerifiedBaseline(t.product, t.productId(), effectiveSourceType())
                        ||(t.product.requiresLegacyIncrementalReceipt()
                                ||t.product.legacyIncrementalBaseline()||JdbcVendorProfiles.allowsLegacyBaseline(t.productId())
                                ||t.product.usesProductSessionWriter()
                                ||sqlTarget!=null&&(sqlTarget.supportsLockedBaseline()||sqlTarget.precreatesBaselineOwnership()||sqlTarget.supportsSessionLockedBaseline()))
                                &&supportsLegacyTask(LegacyTaskFeature.DEFAULT_TARGET_PAIRING))
                        &&!t.existingForeignKeys&&t.uniquePolicy==JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;
                boolean analyticalBaseline = legacyAnalytical(t) && AnalyticalTargets.operations(t.productId())
                        .allowsIncrementalOnly(TaskScopes.target(this, t), legacyAnalyticalOptions(t));
                boolean positionOnly = sqlTarget != null && sqlTarget.supportsPositionOnlyStart(taskScope, source.captureRouteId);
                if(!messageStart&&!existingDatabase&&!analyticalBaseline&&!positionOnly)
                    throw new IllegalArgumentException("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE");
            }
            t.validateLegacyAnalyticalGroups(true);
            if (legacyAnalytical(t))
                AnalyticalTargets.operations(t.productId()).validateBaseline(TaskScopes.target(this, t),
                        legacyAnalyticalOptions(t), new AnalyticalOperations.BaselineStart(
                                "LOCAL".equals(journal.mode), hasFlatHistoricalStart()));
            if(t.existingForeignKeys){
                var jdbc = JdbcTargets.find(t.productId());
                if (jdbc == null || !jdbc.provider().supportsReferenceConstraints(effectiveSourceType()))
                    throw new IllegalArgumentException(LegacyJdbcOperations.name("foreignKeyProfileRequired", "FOREIGN_KEY_PROFILE_REQUIRED"));
            }
            t.validateLegacyJdbcOptions();
            if (t.preserveNativeTypes || t.nativeTypeProfile != null) {
                if (fidelityPlan != null) throw new IllegalArgumentException("FIDELITY_LEGACY_PROFILE_CONFLICT");
                if (t.preserveNativeTypes && t.nativeTypeProfile != null)
                    throw new IllegalArgumentException("TARGET_NATIVE_TYPE_PROFILE_CONFLICT");
                var pairing = JdbcTargetPairings.find(effectiveSourceType(), t.productId());
                if (!t.product.jdbcSink() || pairing == null || (t.preserveNativeTypes
                        ? !pairing.supportsNativeTypes() : !pairing.nativeTypeProfiles().contains(t.nativeTypeProfile)))
                    throw new IllegalArgumentException("TARGET_NATIVE_TYPE_PROFILE_UNSUPPORTED");
            }
            boolean messaging = t.product != null && t.product.messaging();
            t.validateLegacyAnalyticalGroups(false);
            if (legacyAnalytical(t)) {
                var profile = AnalyticalTargetV1.product(t.productId());
                var configuration = analyticalConfiguration(t);
                if (t.messaging != null || configuration == null)
                    throw new IllegalArgumentException(profile.invalidConfigurationCode());
                var operations = AnalyticalTargets.operations(t.productId());
                operations.validateV1Options(TaskScopes.target(this, t), analyticalLogin(t),
                        configuration.options(), configuration.maximumMessageBytes());
                operations.validateMappings(t.metadataSchema, t.mappings);
                t.setLegacyAnalyticalGroup(profile.group(), configuration.document());
            } else if (!t.providedAnalytical()) {
                if (messaging) validateMessaging(t);
                else {
                    if (!t.providedFile() && !t.providedNative() && !t.providedJdbc()
                            && t.product != TargetProduct.PROVIDED_CATALOG && !StatefulTargets.supports(t.productId()))
                        url(t.product, t.productId(), t.url);
                    if (t.messaging != null) throw new IllegalArgumentException("MESSAGING_OPTIONS_ON_SQL_TARGET");
                }
            }
            if ((!messaging && !t.providedNative() && !t.providedFile()
                    && (t.username == null || t.username.isEmpty()))
                    || t.uniquePolicy == null || t.mappings == null || t.mappings.isEmpty())
                throw new IllegalArgumentException("TARGET_CONFIG_INVALID");
            Sql.pg(t.metadataSchema);if(legacyAnalytical(t))AnalyticalTargets.operations(t.productId()).validateNamespace(t.metadataSchema);
            var legacyWriter = JdbcTargets.legacyWriter(t.product);
            if (CatalogSnapshotSource.supports(effectiveSourceType()) && legacyWriter != null
                    && legacyWriter.sameServer(source.jdbc.url, t.url)
                    && java.util.stream.Stream.concat(t.mappings.values().stream(), java.util.stream.Stream.of(t.metadataSchema))
                            .anyMatch(db::contains))
                throw new IllegalArgumentException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
            if(t.messaging!=null&&t.messaging.retainPublicationAttempts&&!DestinationGapNotice.supports(t)
                    &&!messageRecoveryTopology.supportsAttempts(t))
                throw new IllegalArgumentException("PUBLICATION_ATTEMPT_PROFILE_REQUIRED");
            if((t.physicalMessageTarget() || BrokerMessageBindings.uniqueFixedTopic(t))
                    &&!destinations.add(t.productId()+":"+t.url.toLowerCase(Locale.ROOT)+":"+t.messaging.topic))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            messageRecoveryTopology.add(t);
            if (BrokerMessageBindings.uniqueTarget(t.productId())
                    && !destinations.add(t.productId() + ":" + MessageConnectors.require(t.productId()).provider()
                            .destinationKey(BrokerMessageBindings.targetSettings(t))))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            var messageProfile = MessageConnectorV1.destination(t.productId());
            if (messageProfile != null && messageProfile.streamClaimPrefix() != null
                    && !destinations.add(t.productId() + ":" + MessageConnectors.require(t.productId()).provider()
                            .destinationKey(MessagePublishers.streamSettings(t))))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            if (BrokerMessageBindings.providerClaims(t.productId())) {
                for (String claim : MessageConnectors.require(t.productId()).provider()
                        .destinationClaims(BrokerMessageBindings.targetSettings(t)))
                    if (!destinations.add(t.productId() + ":" + claim))
                        throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            }
            boolean sharedNamespace=sqlTarget!=null&&sqlTarget.usesConnectedDatabase();
            if (sqlTarget!=null) sqlTarget.validateMappings(TaskScopes.target(this, t),t.metadataSchema,t.mappings.values());
            Set<String> local=new HashSet<>();for(Map.Entry<String,String> mapping:t.mappings.entrySet()){
                if(!db.contains(mapping.getKey()))throw new IllegalArgumentException("UNDECLARED_SOURCE_DATABASE");Sql.pg(mapping.getValue());if(legacyAnalytical(t))AnalyticalTargets.operations(t.productId()).validateNamespace(mapping.getValue());
                if (messaging && !(MessageConnectorV1.destination(t.productId()) != null
                        ? MessageConnectors.require(t.productId()).provider().legacyNamespaceValid(t.messaging.stream, mapping.getValue())
                        : mapping.getValue().matches("[A-Za-z][A-Za-z0-9_]{0,62}")))
                    throw new IllegalArgumentException("MESSAGE_NAMESPACE_INVALID");
                if((!messaging&&!sharedNamespace&&t.metadataSchema.equalsIgnoreCase(mapping.getValue()))||!local.add(mapping.getValue().toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
                mapped.add(mapping.getKey());
            }
            TableRouting routing=t.routing();
            if(routing.configured()&&(t.existingForeignKeys||journal.splitStoreHandoff))
                throw new IllegalArgumentException("TABLE_ROUTING_PROFILE_UNSUPPORTED");
            if(t.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded)
                    &&(!supportsLegacyTask(LegacyTaskFeature.HASH_ROUTING)||t.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY
                    ||t.uniquePolicy!=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS||journal.managedWriter||journal.replicateLocalJournal))
                throw new IllegalArgumentException("HASH_SHARD_PROFILE_UNSUPPORTED");
            String publication = BrokerMessageBindings.namedPublicationClaim(t);
            if (publication != null) {
                if (!destinations.add(targetEndpointKey(t, includesProvidedJdbc) + "\u0000" + publication))
                    throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            } else if (!BrokerMessageBindings.singleLog(t.productId())) {
                var scopes=new HashSet<String>();
                for(String namespace:routing.namespaces())scopes.add(namespace.toLowerCase(Locale.ROOT));
                String endpointKey = targetEndpointKey(t, includesProvidedJdbc);
                for(String namespace:scopes)if(!destinations.add(endpointKey+"\u0000"+namespace))
                    throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
            }
            if(!messaging){
                String endpoint=targetEndpointKey(t, includesProvidedJdbc)+"\u0000";
                targetMetadata.add(endpoint+t.metadataSchema.toLowerCase(Locale.ROOT));
                if(!sharedNamespace){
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
        MessageDestinationReservations.validate(this);
        validateShardBuckets();
        if (datasetRouting != null) datasetRouting.validate(this);
        messageRecoveryTopology.validateRoutes();
        if(!mapped.equals(db))throw new IllegalArgumentException("SOURCE_DATABASE_WITHOUT_TARGET");
        if (journal.replicateLocalJournal && (!"LOCAL".equals(journal.mode) || publicationHistoryFromFirstSend
                || targets.stream().anyMatch(target -> !target.product.jdbcSink()))) {
            throw new IllegalArgumentException("DATA_REPLICA_TRANSACTIONAL_TARGET_REQUIRED");
        }
        if(journal.automaticFailover && (!journal.replicateLocalJournal || !supportsLegacyTask(LegacyTaskFeature.AUTOMATIC_FAILOVER)
                || targets.stream().anyMatch(target -> !JdbcTargets.supportsRecovery(
                        target.productId(), JdbcTargetProvider.RecoveryCapability.AUTOMATIC_FAILOVER)))) {
            throw new IllegalArgumentException("AUTOMATIC_FAILOVER_PROFILE_UNSUPPORTED");
        }
        messageRecoveryTopology.validateHistoryOrigin();
        if ((publicationHistoryFromFirstSend || journal.splitStoreHandoff || journal.replicateLocalJournal)
                && targets.stream().anyMatch(target -> target.effectiveSyncMode() != SyncMode.SNAPSHOT_AND_INCREMENTAL))
            throw new IllegalArgumentException("TARGET_SYNC_MODE_UNSUPPORTED_PROFILE");
        if("EXTERNAL".equals(journal.mode)){
            var connection = externalJournalConnection();
            if (connection == null) url(journal.product,journal.productId(),journal.url);
            else if (journal.url == null || !journal.url.startsWith(connection.endpointPrefix()))
                throw new IllegalArgumentException("TARGET_URL_INVALID");
            if (journal.providedProduct()) JournalStores.require(journal.productId()).validateEndpoint(journal.url);
            if(journal.username==null||journal.username.isBlank())throw new IllegalArgumentException("JOURNAL_USERNAME_REQUIRED");
            Sql.pg(journal.namespace);
            JournalStores.validateNamespace(journal.productId(), journal.namespace, journal.username);
        }
        else if("LOCAL".equals(journal.mode)){Path path=localPath();if(path.toString().indexOf(';')>=0||path.toString().chars().anyMatch(ch->ch<32))throw new IllegalArgumentException("LOCAL_JOURNAL_PATH_INVALID");}
        else throw new IllegalArgumentException("JOURNAL_MODE_INVALID");
        if(journal.managedWriter&&journal.writerAssignment==null)throw new IllegalArgumentException("WRITER_ASSIGNMENT_REQUIRED");
        if(journal.splitStoreHandoff&&!journal.managedWriter)
            throw new IllegalArgumentException("HANDOFF_SPLIT_PROFILE_INVALID");
        if(journal.writerAssignment!=null&&(!JournalWriterAssignment.validId(journal.writerAssignment)
                ||!"EXTERNAL".equals(journal.mode)||!JournalStores.supportsWriterAssignment(journal.productId())
                ||!supportsLegacyTask(LegacyTaskFeature.WRITER_ASSIGNMENT)||targets.size()>8
                ||targets.stream().anyMatch(target->!JournalStores.supportsWriterTarget(journal.productId(),target.productId()))))
            throw new IllegalArgumentException("WRITER_ASSIGNMENT_PROFILE_UNSUPPORTED");
        io.github.rivomesh.platform.ReplicationDirectory.validateTask(this, null);
    }
    private JournalStoreProvider.ConnectionProfile externalJournalConnection() {
        if (journal.providedProduct()) return JournalStores.requireExternalConnection(journal.productId());
        if (!externalJournalProduct(journal.productId())) throw new IllegalArgumentException("JOURNAL_PRODUCT_NOT_ENABLED");
        if (journal.product.mppCatalog()) AnalyticalJdbcProfile.mpp(journal.productId());
        var provider = JournalStores.provider(journal.productId());
        return provider == null ? null : provider.connectionProfile();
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
                var provider = JdbcTargets.require(target.productId()).provider();
                String database = provider.endpointDatabase(target.url);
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
        var entry = AnalyticalTargets.find(target.productId());
        var pairing = entry != null && entry.problem() == null ? entry.provider().taskPairing() : null;
        boolean sourceAllowed = pairing == null ? supportsLegacyTask(LegacyTaskFeature.DEFAULT_TARGET_PAIRING)
                : pairing.supports(TaskScopes.target(this, target));
        if (!sourceAllowed || target.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY
                || !"LOCAL".equals(journal.mode) || journal.replicateLocalJournal || target.reuseBusinessStructure()
                || target.uniquePolicy != JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS
                || target.messaging != null || !target.legacyAnalyticalGroups.isEmpty()
                || target.tableRoutes == null || !target.tableRoutes.isEmpty() || target.explicitTablesOnly)
            throw new IllegalArgumentException("ANALYTICAL_TARGET_PROFILE_UNSUPPORTED");
        var provider = AnalyticalTargets.require(target.productId());
        provider.provider().validateLogin(new io.github.rivomesh.api.AnalyticalTargetProvider.Login(
                target.url, target.username, target.password));
        provider.provider().validateOptions(target.analyticalOptions(provider));
        target.connectorKind = "ANALYTICAL";
    }

    public String routingEndpoint(Target target) {
        return targetEndpointKey(target, targets.stream().anyMatch(Target::providedJdbc));
    }

    private static String targetEndpointKey(Target target, boolean includesProvidedJdbc) {
        String endpoint = io.github.rivomesh.platform.WorkerJdbcTrust.nativeEndpoint(target.productId(), target.url);
        if (target.providedJdbc())
            return JdbcTargets.require(target.productId()).provider().destinationKey(endpoint).toLowerCase(Locale.ROOT);
        if (includesProvidedJdbc && JdbcTargets.legacy(target.productId())) {
            try {
                return JdbcTargets.require(target.productId()).provider().destinationKey(endpoint).toLowerCase(Locale.ROOT);
            } catch (IllegalArgumentException unsupportedAddress) {
                // The V1 driver also accepts addresses that have no single-host key.
            }
        }
        return endpoint.split("\\?", 2)[0].toLowerCase(Locale.ROOT);
    }

    private void validateProvidedJdbc(Target target) {
        var policy = target.jdbcPolicy();
        var provider = policy.entry().provider();
        var scope = TaskScopes.target(this, target);
        var profile = provider.taskPairing();
        boolean admitted = profile != null ? profile.supports(scope)
                : supportsLegacyTask(LegacyTaskFeature.DEFAULT_TARGET_PAIRING) || DatabaseSourceV1.ownsOptions(effectiveSourceType())
                    || PipelineFileSnapshots.supportsExternalJdbcTarget(this, target);
        boolean incrementalBaseline = target.effectiveSyncMode() != SyncMode.INCREMENTAL_ONLY
                || JdbcTargets.supportsRecovery(target.productId(), JdbcTargetProvider.RecoveryCapability.VERIFIED_BASELINE);
        var capture = historicalCapture();
        boolean legacyPair = capture != null && capture.pairing() != null && JdbcTargets.supportsCapture(target.productId(), capture.pairing());
        boolean journalAdmitted = profile == null ? "LOCAL".equals(journal.mode)
                || "EXTERNAL".equals(journal.mode) && provider.externalJournalProducts().contains(journal.productId())
                : profile.supportsJournal(journal.mode, journal.productId());
        if (!(admitted || profile == null && legacyPair) || !incrementalBaseline || !journalAdmitted || journal.replicateLocalJournal
                || target.reuseBusinessStructure() && !legacyPair || target.existingForeignKeys
                || target.tableRoutes == null || !target.tableRoutes.isEmpty() || target.explicitTablesOnly)
            throw new IllegalArgumentException("JDBC_TARGET_PROFILE_UNSUPPORTED");
        provider.validateTask(scope);
        provider.validateEndpoint(target.url);
        provider.validateOptions(policy.options());
        target.connectorKind = "JDBC";
    }

    private void validateProvidedMessage(Target target, Set<String> destinations) {
        var provider = MessageConnectors.require(target.productId());
        var pairing = provider.provider().taskPairing();
        boolean sourceAllowed = pairing == null ? supportsLegacyTask(LegacyTaskFeature.DEFAULT_TARGET_PAIRING)
                || DatabaseSourceV1.ownsOptions(effectiveSourceType()) : pairing.supports(TaskScopes.target(this, target));
        if (!sourceAllowed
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
        if (BrokerMessageBindings.validateBoundedTarget(target)) return;
        BrokerMessageBindings.validateUnboundedTarget(target);
        BrokerMessageBindings.validateTargetEndpoints(target);
        PreparedMessageTargets.validateDestination(target);
        if(m.gapNotice&&!DestinationGapNotice.supports(target))
            throw new IllegalArgumentException("DESTINATION_GAP_TARGET_UNSUPPORTED");
        PreparedMessageTargets.validateConfiguration(target);
        if (MessageConnectorV1.known(target.productId()))
            MessageConnectors.require(target.productId()).provider().validateLegacyDestination(target.url, m.stream, m.endpoints);
        BrokerMessageBindings.validateTargetProfile(target);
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
        s.publicationEvidenceTargets=targets.stream().filter(target->target.physicalMessageTarget())
                .map(target->target.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        s.fixedPublicationTopics=targets.stream().filter(t->t.physicalMessageTarget()&&t.messaging.physicalTopic!=null)
                .collect(java.util.stream.Collectors.toUnmodifiableMap(t->t.id,t->t.messaging.physicalTopic));
        s.publicationAttemptTargets=targets.stream()
                .filter(t->t.messaging!=null&&t.messaging.retainPublicationAttempts)
                .map(t->t.id).collect(java.util.stream.Collectors.toUnmodifiableSet());
        s.publicationOwnershipGrant=publicationOwnershipGrant;
        String type=effectiveSourceType();
        var sourceEvidence=DatabaseSources.journalEvidence(type);
        s.sourceEvidenceProduct=sourceEvidence.relationChanges() ? type : null;
        s.deliveryTiming=sourceEvidence.deliveryTiming()||journal.writerAssignment==null&&DatabaseSources.legacyFlat(type)
                &&DatabaseSources.flatDeliveryTimingEvidence(type, PipelineSources.flatSettings(type, source));
        if ("LOCAL".equals(journal.mode)) {
            var storage = EmbeddedStorage.require();
            s.driver = storage.driver();
            s.url = storage.url(localPath().resolve("rivomesh"), FileMode.JOURNAL);
        }
        else {
            var connection = externalJournalConnection();
            if (journal.product != null && journal.product.genericJdbcProduct())
                s.setLegacyProductId(journal.productId());
            else s.product = journal.product;
            if (journal.providedProduct()) s.providerProduct = journal.productId();
            s.driver=connection == null ? driver(journal.product,journal.productId()) : connection.driver();
            s.url=journal.url;s.username=journal.username;s.password=journal.password;
        }
        return s;
    }
    @com.fasterxml.jackson.annotation.JsonIgnore
    PublicationOwnership.Grant publicationOwnershipGrant;
    public JdbcSink.Settings targetSettings(Target target, String generation) {
        return targetSettings(target,generation,fidelityPlan!=null);
    }

    JdbcSink.Settings targetSettings(Target target, String generation, boolean negotiated) {
        var settings = new JdbcSink.Settings();
        settings.requireNewTables = datasetRouting != null;
        settings.id = target.id;
        settings.pipelineId = pipelineId;
        settings.generation = generation;
        settings.fingerprint = fingerprint();
        settings.driver = targetDriver(target);
        settings.product = target.product;
        if (target.product.mppCatalog()) settings.mppProduct = target.productId();
        if (target.product.storesLegacyProductId()) settings.legacyProduct = target.productId();
        settings.jdbcPolicy = target.jdbcPolicy();
        if (ReceiptMigrations.supports(target.productId()) && "LOCAL".equals(journal.mode)) {
            settings.receiptJournalDirectory = localDirectory();
            settings.receiptJournalNamespace = journal.namespace;
        }
        settings.incrementalOnly = target.effectiveSyncMode() == SyncMode.INCREMENTAL_ONLY;
        settings.reuseBusinessStructure = target.reuseBusinessStructure();
        settings.preserveNativeTypes = target.preserveNativeTypes;
        settings.nativeTypeProfile = target.typeProfile(effectiveSourceType(),negotiated);
        settings.sourceProduct = effectiveSourceType();
        settings.url = target.url;
        settings.username = target.username;
        settings.password = target.password;
        settings.metadataSchema = target.metadataSchema;
        if (negotiated && JdbcTargetPairings.find(settings.sourceProduct,target.productId())
                instanceof io.github.rivomesh.api.JdbcTargetPairing.NativePlan plan)
            settings.nativePlan = plan;
        settings.uniquePolicy = settings.nativePlan == null ? target.uniquePolicy : JdbcSink.UniquePolicy.PRESERVE;
        settings.existingForeignKeys = target.existingForeignKeys;
        settings.acknowledgeTextConversions = target.acknowledgesTextConversions();
        settings.databases = new TreeMap<>(target.mappings);
        settings.tableRoutes = List.copyOf(target.tableRoutes);
        settings.explicitTablesOnly = target.explicitTablesOnly;
        return settings;
    }

    public StatefulTargetProvider.Settings statefulSettings(Target target, String generation) {
        return target.statefulSettings(generation, generation == null ? null : fingerprint());
    }

    public AnalyticalTargetProvider.Settings analyticalSettings(Target target, String generation) {
        var options = target.providedAnalytical() ? target.analyticalOptions(AnalyticalTargets.require(target.productId()))
                : legacyAnalyticalOptions(target);
        return new AnalyticalTargetProvider.Settings(analyticalLogin(target), pipelineId, target.id, generation,
                fingerprint(), target.metadataSchema, target.mappings, target.routing(), RowValues::canonical, options);
    }

    public static AnalyticalTargetProvider.Login analyticalLogin(Target target) {
        return new AnalyticalTargetProvider.Login(target.url, target.username, target.password);
    }

    static boolean legacyAnalytical(Target target) {
        return AnalyticalTargets.legacy(target.productId());
    }

    private static AnalyticalOperations.V1Configuration analyticalConfiguration(Target target) {
        var profile = AnalyticalTargetV1.product(target.productId());
        if (profile == null) return null;
        JsonNode document = target.legacyAnalyticalGroup(profile.group());
        if (document == null && !profile.defaultsWhenAbsent()) return null;
        return AnalyticalTargets.operations(target.productId()).legacyConfiguration(document);
    }

    static int v1AnalyticalMessageLimit(Target target) {
        var configuration = analyticalConfiguration(target);
        if (configuration == null) throw new IllegalArgumentException(target.productId() + "_CONFIG_INVALID");
        return configuration.maximumMessageBytes();
    }

    public static Map<String, String> legacyAnalyticalOptions(Target target) {
        var configuration = analyticalConfiguration(target);
        return configuration == null ? Map.of() : configuration.options();
    }

    boolean configuredHistoricalPreview() {
        var profile = DatabaseSourceV1.find(effectiveSourceType());
        return profile != null && profile.historicalPreview() && profile.optionsObject(source) != null
                && profile.historicalSettingsAllowed(source) && historicalMessageTargets();
    }

    boolean configuredSourceHistoricalStart(){
        String type = effectiveSourceType();
        var profile = DatabaseSourceV1.find(type);
        return profile != null && profile.historicalStart(source, type);
    }

    DatabaseSourceProvider.LegacyTask.HistoricalCapture historicalCapture() {
        if (!(DatabaseSources.find(effectiveSourceType()) instanceof DatabaseSourceProvider.LegacyTask<?> provider))
            return null;
        boolean full = targets.stream().allMatch(target -> target != null
                && target.effectiveSyncMode() == SyncMode.SNAPSHOT_AND_INCREMENTAL);
        return provider.historicalCapture(source.legacySourceDocuments(), full);
    }

    boolean jdbcHistoricalStart(DatabaseSourceProvider.LegacyTask.HistoricalCapture capture) {
        return capture != null && capture.pairing() != null && (capture.jdbcByDefault()
                || targets.stream().anyMatch(target -> target != null && (target.providedJdbc()
                        || JdbcTargets.supportsCapture(target.productId(), capture.pairing()))));
    }

    static boolean fullHistoricalCapture(DatabaseSourceProvider.LegacyTask.HistoricalCapture capture) {
        return capture != null && capture.pairing() != null
                && capture.pairing().mode() == TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL;
    }

    private boolean historicalJdbcTargets(DatabaseSourceProvider.LegacyTask.HistoricalCapture capture) {
        var mode = fullHistoricalCapture(capture) ? SyncMode.SNAPSHOT_AND_INCREMENTAL : SyncMode.INCREMENTAL_ONLY;
        return targets.stream().allMatch(target -> target != null && JdbcTargets.supportsCapture(target.productId(), capture.pairing())
                && target.effectiveSyncMode() == mode && (mode != SyncMode.INCREMENTAL_ONLY || target.reuseBusinessStructure())
                && !target.existingForeignKeys && target.uniquePolicy == JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS);
    }

    private boolean historicalMessageTargets(){
        return targets.stream().allMatch(target->target!=null&&target.product!=null&&target.product.messaging()
                &&target.effectiveSyncMode()==SyncMode.INCREMENTAL_ONLY
                &&(target.messaging==null||!target.messaging.retainPublicationAttempts));
    }

    public String fingerprint(){return fingerprint(true,true);}

    public String fingerprintWithoutTableRoutes(){return fingerprint(false,true);}

    public String fingerprintBeforePinning(){return fingerprint(true,false);}

    /** Limit automatic enrollment to installed, negotiated, one-to-one writers. */
    public boolean requiresNativePlan() {
        return datasetRouting==null && !targets.isEmpty() && targets.stream().allMatch(t ->
                t.nativeTypeProfile==null && !t.preserveNativeTypes && t.typeProfile(effectiveSourceType(),true)!=null);
    }

    private String fingerprint(boolean includeTableRoutes,boolean includeFidelity){
        Map<String,Object> identity=new TreeMap<>();identity.put("version",PHYSICAL_IDENTITY_VERSION);identity.put("pipelineId",pipelineId);identity.put("sourceId",source.clusterId);
        if (datasetRouting != null) identity.put("datasetRouting", Codec.JSON.convertValue(datasetRouting, Map.class));
        if (includeFidelity && fidelityPlan != null) identity.put("fidelityPlan", fidelityPlan);
        if(source.captureRouteId!=null)identity.put("captureRouteId",source.captureRouteId);
        identity.put("topology",source.topology);identity.put("jdbcOptions",source.jdbcOptions);identity.put("databases",new TreeSet<>(databases));
        if ("EXTERNAL".equals(journal.mode) && journal.providedProduct()) {
            var profile = JournalStores.require(journal.productId()).profile();
            identity.put("journalConnector", Map.of("product", profile.product(), "profile", profile.id()));
        }
        if(!sourceTables.isEmpty()){
            var selectedTables=new TreeMap<String,Set<String>>();
            sourceTables.forEach((schema,names)->selectedTables.put(schema,new TreeSet<>(names)));
            identity.put("sourceTables",selectedTables);
        }
        var configured = DatabaseSourceV1.find(effectiveSourceType());
        if(configured!=null){
            configured.addIdentity(source,effectiveSourceType(),identity);
            source.addLegacyNativeIdentity(identity);
        }else if (DatabaseSourceProvider.KIND.equals(source.connectorKind)) {
            identity.put("sourceType", effectiveSourceType());
            identity.put("sourceDatabase", source.database);
            identity.put("sourceUrl", source.jdbc == null ? null : source.jdbc.url);
        }else if (PipelineFileSnapshots.selected(this) && !SnapshotFiles.legacy(effectiveSourceType())) {
            identity.put("sourceType", effectiveSourceType());
            identity.put("sourceConnectorProfile", SnapshotFiles.require(effectiveSourceType()).profile().id());
            identity.put("sourceUrl", source.jdbc.url);
        }else if(VendorJdbcSnapshotSource.supports(effectiveSourceType())||CatalogSnapshotSource.supports(effectiveSourceType())
                ||AnalyticalTargets.legacy(effectiveSourceType())||StatefulTargets.supports(effectiveSourceType())||PipelineNativeSnapshots.selected(this)||SnapshotFiles.legacy(effectiveSourceType())){
            identity.put("sourceType", effectiveSourceType());
            identity.put("sourceDatabase", source.database);
            identity.put("sourceUrl", source.jdbc.url);
            if (PipelineNativeSnapshots.selected(this) && !NativeSnapshots.legacy(effectiveSourceType()))
                identity.put("sourceConnectorProfile", NativeSnapshots.require(effectiveSourceType()).profile().id());
            var compatibility = compatibleCapture();
            if (compatibility != null) identity.putAll(compatibility.identity(Model.JSON.valueToTree(source)));
            else if (!onlySnapshots()) {
                var adapter=DatabaseSources.compatibleSnapshot(effectiveSourceType());
                if (io.github.rivomesh.api.PublishedAppendFeed.find(effectiveSourceType())!=null)
                    identity.put("captureProtocol",io.github.rivomesh.api.PublishedAppendFeed.PROTOCOL);
                else if (adapter!=null && adapter.changeProtocol()!=null) identity.put("captureProtocol",adapter.changeProtocol());
                else if (VendorJdbcSnapshotSource.supports(effectiveSourceType())) identity.put("captureProtocol","TRANSACTIONAL_OUTBOX_V1");
                else if (PipelineNativeSnapshots.selected(this)) identity.put("captureProtocol",NativeSnapshots.require(effectiveSourceType()).changeProtocol());
            }
        }
        if (BrokerMessageBindings.source(effectiveSourceType()))
            BrokerMessageBindings.fingerprintSource(this, identity);
        else if (MessageConnectorV1.source(effectiveSourceType()) != null)
            MessageSourceTasks.fingerprintV1(this, identity);
        else if (MessageSourceTasks.usesProviderSettings(source, effectiveSourceType()))
            MessageSourceTasks.fingerprintProviderSettings(this, identity);
        identity.replaceAll((key, value) -> value instanceof String url
                ? io.github.rivomesh.platform.WorkerJdbcTrust.connectionIdentity(url) : value);
        identity.putAll(flatHistoricalOptions);
        if(publicationHistoryFromFirstSend)identity.put(MessageRecoveryV1.HISTORY_PROPERTY,true);
        Map<String,SyncMode> syncModes=new TreeMap<>();
        for(Target target:targets)if(target.effectiveSyncMode()!=SyncMode.SNAPSHOT_AND_INCREMENTAL)
            syncModes.put(target.id,target.effectiveSyncMode());
        if(!syncModes.isEmpty())identity.put("targetSyncModes",syncModes);
        for (var profile : AnalyticalTargetV1.profiles()) {
            Map<String, JsonNode> baselines = new TreeMap<>();
            for (var target : targets) {
                var group = target.legacyAnalyticalGroup(profile.group());
                if (group != null && group.hasNonNull(profile.baselineField()))
                    baselines.put(target.id, group.get(profile.baselineField()));
            }
            if (!baselines.isEmpty()) identity.put(profile.baselineIdentity(), baselines);
        }
        PreparedMessageTargets.appendFingerprint(targets, identity);
        Map<String,Object> routes=new TreeMap<>();
        for(Target target:targets)if(!target.tableRoutes.isEmpty())
            routes.put(target.id,Map.of("explicitOnly",target.explicitTablesOnly,
                    "rules",target.tableRoutes.stream().sorted(Comparator.comparing(TableRouting.Rule::sourceDatabase)
                            .thenComparing(TableRouting.Rule::sourceTable)).toList()));
        if(includeTableRoutes&&!routes.isEmpty())identity.put("targetTableRoutes",routes);
        // Keep the recorded standalone Huawei receipt identity when reading a task created before the product merge.
        Map<String,Object> outputs=new TreeMap<>();for(Target t:targets){Map<String,Object> output=new TreeMap<>();output.put("product",t.providerProduct!=null?t.productId():t.product.fingerprintProduct());output.put("url",io.github.rivomesh.platform.WorkerJdbcTrust.connectionIdentity(t.url));t.legacyNativeOptions.forEach((group, value) -> output.put(NativeSnapshotV1.option(group).key(), value));output.put("metadataSchema",t.metadataSchema);output.put("mappings",new TreeMap<>(t.mappings));output.put("uniquePolicy",t.uniquePolicy);if(t.existingForeignKeys)output.put(LegacyJdbcOperations.property("existingForeignKeys"),true);String optionGroup=JdbcTargetOptionsV1.group(t.productId());if(optionGroup!=null)output.put("storageProfile",JdbcTargetOptionsV1.profile(optionGroup).storageProfile());if(legacyAnalytical(t))output.putAll(analyticalConfiguration(t).identity());if(t.product!=null&&t.product.messaging())output.put("messaging",BrokerMessageBindings.fingerprintTarget(t));if(t.product==TargetProduct.PROVIDED_MESSAGE){var entry=MessageConnectors.require(t.productId());output.put("connectorProfile",entry.profile().profile());output.put("connectorOptions",MessageConnectors.identityOptions(entry,t.normalizedConnectorOptions(entry)));}if(t.providedJdbc()){
            var policy=t.jdbcPolicy();
            output.put("connectorProfile",policy.entry().profile().id());
            if (policy.entry().providerEngine()) output.put("connectorEngine",policy.entry().engineId());
            var options=new TreeMap<>(policy.options());
            policy.entry().profile().options().stream().filter(option->!option.physicalIdentity())
                    .forEach(option->options.remove(option.key()));
            output.put("connectorOptions",options);
        }else if(t.providedNative()&&!NativeSnapshots.legacy(t.productId())){
            output.put("connectorProfile", NativeSnapshots.require(t.productId()).profile().id());
            output.put("connectorOptions", t.nativeSettings(null).options());
            var protocol=NativeSnapshots.require(t.productId()).sinkChangeProtocol();
            if(protocol!=null && t.effectiveSyncMode()==SyncMode.SNAPSHOT_AND_INCREMENTAL)
                output.put("deliveryProtocol",protocol);
        }else if(t.providedFile()&&!SnapshotFiles.legacy(t.productId())){
            output.put("connectorProfile", SnapshotFiles.require(t.productId()).profile().id());
        }else if(t.providedAnalytical()){
            var entry=AnalyticalTargets.require(t.productId());
            output.put("connectorProfile",entry.profile().id());
            if(entry.providerEngine())output.put("connectorEngine",entry.engineId());
            var options=new TreeMap<>(t.analyticalOptions(entry));
            entry.profile().options().stream().filter(option->!option.physicalIdentity())
                    .forEach(option->options.remove(option.key()));
            output.put("connectorOptions",options);
        }if(t.preserveNativeTypes)output.put("preserveNativeTypes",true);
        if (t.nativeTypeProfile != null) output.put("nativeTypeProfile", t.nativeTypeProfile);
        outputs.put(t.id,output);}identity.put("targets",outputs);return Codec.sha256(Codec.encode(identity));
    }
    public List<String> subscribers(){List<String> ids=new ArrayList<>();for(Target target:targets)ids.add(target.id);return ids;}
    /** Resolve the same physical tables for projection, fidelity checks and destination preflight.
     * The returned lookup is scoped to one discovery, never cached across schema revisions. */
    public java.util.function.Function<String,List<TableSchema>> destinationTables(List<TableSchema> inputs) {
        if (datasetRouting == null) return ignored -> inputs;
        return datasetRouting.compile(this,inputs)::tables;
    }

    public boolean onlySnapshots() {
        return targets.stream().allMatch(target -> target != null && target.effectiveSyncMode() == SyncMode.SNAPSHOT_ONLY);
    }
    public Path localDirectory(){return localPath();}
    public void prepareLocalDirectory()throws Exception{if("LOCAL".equals(journal.mode)){Path directory=localPath();if(Files.isSymbolicLink(directory))throw new IllegalArgumentException("LOCAL_JOURNAL_SYMLINK");Files.createDirectories(directory);try{Files.setPosixFilePermissions(directory,java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));}catch(UnsupportedOperationException ignored){/* platform ACLs apply */}}}
    public JdbcJournal.Settings existingJournalSettings(){JdbcJournal.Settings s=journalSettings();if("LOCAL".equals(journal.mode)){if(!Files.isRegularFile(localPath().resolve("rivomesh.mv.db")))throw new IllegalStateException("JOURNAL_NOT_INITIALIZED");s.url=EmbeddedStorage.require().existingJournalUrl(s.url);}return s;}
}
