package io.github.rivomesh.cdc;

import io.github.rivomesh.api.EmbeddedStorage;


import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineValidationBarrier;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.PgRelationChecks;
import io.github.rivomesh.api.JdbcLegacyWriter;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetPairing;
import io.github.rivomesh.api.JdbcTargetProvider.NativeReceiptProfile;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcTargetMaintenance.RelationLock;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.Alteration;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.WitnessScope;
import io.github.rivomesh.recovery.UniqueRestoreOperation;
import io.github.rivomesh.repair.*;
import io.github.rivomesh.validation.ValidationStore;
import java.nio.file.Path;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/** Transactional targets. Every business write shares a local row lock and commit with its checkpoint. */
public final class JdbcSink implements SinkAdapter {
    public static final String DEFAULT_METADATA_NAMESPACE = "sync_meta";
    public enum UniquePolicy { PRESERVE,DOWNGRADE_BUSINESS }
    public static final String ROW_ID=io.github.rivomesh.api.JdbcWritePermissions.KEYLESS_IDENTITY_COLUMN;
    public static final class Settings {
        public String id,pipelineId,generation,fingerprint,driver,url,username="",password="",metadataSchema=DEFAULT_METADATA_NAMESPACE;
        @com.fasterxml.jackson.annotation.JsonIgnore
        public TargetProduct product;
        public JdbcTargets.Policy jdbcPolicy;
        public String mppProduct;
        @com.fasterxml.jackson.annotation.JsonIgnore
        public String legacyProduct;
        @com.fasterxml.jackson.annotation.JsonGetter("product")
        public String wireProduct() {
            return product != null && product.storesLegacyProductId() ? legacyProduct : product == null ? null : product.wireId();
        }
        @com.fasterxml.jackson.annotation.JsonSetter("product")
        public void setWireProduct(String id) {
            product = id == null ? null : TargetProduct.fromName(id);
            legacyProduct = product != null && product.storesLegacyProductId() ? id : null;
        }
        public String productId() {
            if (legacyProduct != null) return legacyProduct;
            if (mppProduct != null) return mppProduct;
            return jdbcPolicy == null ? product == null ? null : product.wireId() : jdbcPolicy.entry().profile().product();
        }
        @com.fasterxml.jackson.annotation.JsonIgnore
        public boolean requireNewTables;
        public java.nio.file.Path receiptJournalDirectory;
        public String receiptJournalNamespace;
        public boolean acknowledgeTextConversions,existingForeignKeys,incrementalOnly;
        public boolean reuseBusinessStructure;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean preserveNativeTypes;
        public String nativeTypeProfile;
        public transient JdbcTargetPairing.NativePlan nativePlan;
        public transient io.github.rivomesh.api.FidelityProvider.Description verifiedOutput;
        public String sourceProduct;
        public UniquePolicy uniquePolicy=UniquePolicy.DOWNGRADE_BUSINESS;
        public Map<String,String> databases=new TreeMap<>();
        public List<TableRouting.Rule> tableRoutes=List.of();
        public boolean explicitTablesOnly;
        JdbcSqlTarget.ReceiptIdentity receiptIdentity() {
            return new JdbcSqlTarget.ReceiptIdentity(pipelineId,id,fingerprint,generation);
        }
        public TableRouting routing(){return new TableRouting(databases,tableRoutes,explicitTablesOnly,product,metadataSchema,productId());}
        NativeReceiptProfile.Scope receiptScope() {
            return new NativeReceiptProfile.Scope(productId(), metadataSchema, routing().namespaces(),
                    pipelineId, id, fingerprint, generation);
        }
    }
    private final Settings settings;
    private final TableRouting routing;
    private final JdbcTargetDialect dialect;
    private final JdbcSqlTarget sqlTarget;
    private final JdbcLegacyWriter legacyWriter;
    private final io.github.rivomesh.api.JdbcSessionWriter sessionWriter;
    private final io.github.rivomesh.api.JdbcTargetProvider.LegacyBusinessCatalog legacyBusinessCatalog;
    private final JdbcTargetDialect.Bootstrap bootstrap;
    private final io.github.rivomesh.api.JdbcTargetProvider.LegacyReceiptProfile legacyReceipt;
    private final SourceAdapter sourceIdentity;
    private final Map<String,TableSchema> schemas=new HashMap<>();
    private Connection anchor;
    private ReceiptLayoutCertificate.Marker certifiedLayout;
    private boolean newReceiptLayout;
    private JdbcSqlTarget.ReceiptNames sqlReceiptNames;
    private NativeReceiptProfile.Layout nativeReceiptLayout;
    private JdbcSqlTarget.ReceiptNames sessionReceiptLayout;
    private boolean skipAware;
    private enum OpenMode { INITIALIZE, EXISTING, RECOVERY, DETACHED }
    public JdbcSink(Settings s)throws Exception{this(s,OpenMode.INITIALIZE);}
    /** Administrative reads/fences must never recreate lost target metadata. */
    public static JdbcSink existing(Settings s)throws Exception{return new JdbcSink(s,OpenMode.EXISTING);}
    public static TargetAdoptionRead adoptionRead(Settings s,long maximumMillis)throws Exception{
        if(JdbcTargets.maintenance(s.product,s.jdbcPolicy)==null)throw new IllegalArgumentException("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");
        if(s.routing().configured())throw new IllegalArgumentException("TABLE_ROUTING_ADOPTION_UNSUPPORTED");
        JdbcSink sink=new JdbcSink(s,OpenMode.DETACHED);
        return new TargetAdoptionRead(sink,s,sink.connect(),maximumMillis);
    }
    public static TargetBaselineAdoption adoptionBootstrap(Settings s, JdbcJournal journal, long maximumMillis)throws Exception{
        if(JdbcTargets.maintenance(s.product,s.jdbcPolicy)==null)throw new IllegalArgumentException("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");
        if(s.routing().configured())throw new IllegalArgumentException("TABLE_ROUTING_ADOPTION_UNSUPPORTED");
        JdbcSink sink=new JdbcSink(s,OpenMode.DETACHED);
        return new TargetBaselineAdoption(sink,s,sink.connect(),journal,maximumMillis);
    }
    public static JdbcSink openWithSourceIdentity(Settings settings, boolean existing, SourceAdapter source) throws Exception {
        return new JdbcSink(settings, existing ? OpenMode.EXISTING : OpenMode.INITIALIZE,
                requiresOpenedDestinationIdentity(settings.productId(), source) ? source : null);
    }

    public static boolean requiresOpenedDestinationIdentity(String targetProduct, SourceAdapter source) {
        return source != null && JdbcTargets.external(targetProduct)
                && DatabaseSources.requiresOpenedJdbcIdentity(source.type());
    }

    public static void checkSeparateSource(Settings settings, SourceAdapter source) throws Exception {
        if (!requiresOpenedDestinationIdentity(settings.productId(), source)) {
            source.requireSeparateDatabase(settings.driver, settings.url, settings.username, settings.password);
            return;
        }
        try (var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password)) {
            connection.setReadOnly(true);
            verifySourceIdentity(connection, settings, source);
        }
    }

    private static void verifySourceIdentity(Connection connection, Settings settings, SourceAdapter source) throws SQLException {
        try {
            var provider = JdbcTargets.require(settings.productId()).provider();
            if (!provider.provesSeparateSource(connection, source.type())
                    && !source.verifySeparateDestinationDatabase(connection, settings.driver, settings.url,
                            settings.username, settings.password))
                throw new IllegalStateException("SOURCE_TARGET_IDENTITY_UNAVAILABLE");
        } catch (SQLException | RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new SQLException("SOURCE_TARGET_IDENTITY_UNAVAILABLE", failure);
        }
    }

    private JdbcSink(Settings s,OpenMode mode)throws Exception{
        this(s, mode, null);
    }

    private JdbcSink(Settings s, OpenMode mode, SourceAdapter sourceIdentity) throws Exception {
        if(s==null||s.product==null||s.uniquePolicy==null||s.fingerprint==null||s.fingerprint.length()!=64||s.generation==null||s.generation.isEmpty()
                ||s.generation.length()>128||s.driver==null||s.url==null||s.databases==null||s.databases.isEmpty())throw new IllegalArgumentException("SINK_CONFIG_INVALID");
        for(String id:Arrays.asList(s.id,s.pipelineId))if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))throw new IllegalArgumentException("SINK_ID_INVALID");
        settings=s;
        this.sourceIdentity=sourceIdentity;
        dialect=JdbcTargets.dialect(s.product,s.jdbcPolicy);
        sqlTarget=JdbcVendorProfiles.sqlTarget(s.productId());
        legacyWriter=JdbcTargets.legacyWriter(s.product);
        legacyBusinessCatalog=JdbcTargets.legacyBusinessCatalog(s.productId());
        sessionWriter=JdbcTargets.sessionWriter(s.product,s.productId());
        bootstrap=dialect == null ? null : dialect.bootstrap();
        q(s.metadataSchema);Set<String> destinations=new HashSet<>();
        if(sqlTarget!=null)sqlTarget.validateNamespaces(s.metadataSchema,s.databases.values());
        for(Map.Entry<String,String> entry:s.databases.entrySet())if(entry.getKey()==null||entry.getKey().isEmpty()||q(entry.getValue())==null||(!usesConnectedDatabase()&&entry.getValue().equalsIgnoreCase(s.metadataSchema))||!destinations.add(entry.getValue().toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("SINK_MAPPING_COLLISION");
        routing=s.routing();
        if(mode==OpenMode.DETACHED){legacyReceipt=null;return;}
        anchor=connect();
        try {
            String product=anchor.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
            if (!(legacyWriter != null && (legacyWriter.matchesDatabaseProduct(product) || legacyWriter.qualifiesWithSessionInspection(s.productId()))
                    || sessionWriter != null && sessionWriter.matchesProductName(product)
                    || dialect != null && dialect.matchesDatabase(anchor)
                    || s.product.mppCatalog() && AnalyticalJdbcProfile.mpp(s.productId()).matchesDatabaseProduct(product)
                    || legacyBusinessCatalog != null && legacyBusinessCatalog.matchesDatabaseProduct(product)
                    || JdbcVendorProfiles.find(s.productId()) != null
                    || EmbeddedStorage.target(s.productId()) != null && EmbeddedStorage.target(s.productId()).matchesDatabase(product)))
                throw new IllegalArgumentException("SINK_PRODUCT_MISMATCH");
            legacyReceipt=JdbcTargets.selectedLegacyReceipt(anchor,s.productId());
            if(s.incrementalOnly&&s.product.requiresLegacyIncrementalReceipt()&&legacyReceipt==null)throw legacyBaselineRequired(s.productId());
            if(s.incrementalOnly&&usesSessionWriter())sessionWriter.requireExistingBaseline(anchor);
            var nativeProfile = legacyReceipt == null ? JdbcTargets.nativeReceipt(s.productId()) : null;
            if (nativeProfile != null) nativeReceiptLayout = nativeProfile.select(anchor, s.receiptScope());
            if (freshReceiptLayout() != null) {
                certifiedLayout=new ReceiptLayoutCertificate(s.productId()).writerLayout(anchor,s,routing.namespaces());
                if (certifiedLayout==null) newReceiptLayout=sqlTarget.freshReceiptLayout().select(anchor,s.metadataSchema,s.receiptIdentity(),routing.namespaces());
            }
            if (sqlTarget!=null) sqlReceiptNames=sqlTarget.selectReceiptNames(anchor,s.receiptIdentity());
            if (usesSessionWriter()) sessionReceiptLayout=observeSessionLayout(anchor,s,mode!=OpenMode.INITIALIZE);
            else requireCurrentLayout(anchor);
            if (mode==OpenMode.INITIALIZE&&certifiedLayout==null) {
                initialize();
                if (nativeReceiptLayout!=null) requireCurrentLayout(anchor);
            }
            skipAware=skipColumns(anchor,mode==OpenMode.RECOVERY)==2;
            if (mode!=OpenMode.INITIALIZE||certifiedLayout!=null) try (RepairConnectionGuard guard=new RepairConnectionGuard(anchor,30000)) {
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
            if (settings.verifiedOutput != null) settings.nativePlan.prepareSession(c,settings.verifiedOutput);
            if (sourceIdentity != null) verifySourceIdentity(c, settings, sourceIdentity);
            if (settings.jdbcPolicy != null && JdbcTargets.external(settings.jdbcPolicy.entry().profile().product()))
                settings.jdbcPolicy.entry().provider().inspect(c);
            if (legacyWriter != null) legacyWriter.inspectWriterSession(c, settings.productId());
            var endpoint = JdbcEndpointProfiles.target(settings.product, settings.productId());
            if (endpoint != null) endpoint.inspect(c, io.github.rivomesh.api.JdbcEndpointProfile.Purpose.WRITE);
            if(nativeReceiptLayout!=null)nativeReceiptLayout.requireEngine(c);
            if (sessionWriter != null) sessionWriter.openWriter(c);
            var vendor = JdbcVendorProfiles.find(settings.productId());
            if (vendor != null) vendor.checkWriter(c, settings.metadataSchema);
            if(settings.product.mppCatalog())AnalyticalJdbcProfile.configureWriter(c,settings.productId());
            if(certifiedLayout!=null&&!certifiedLayout.equals(new ReceiptLayoutCertificate(settings.productId()).writerLayout(c,settings,routing.namespaces())))
                throw new IllegalStateException(ReceiptMigrations.profile(settings.productId()).code("CERTIFICATE_CHANGED"));
            return c;
        }
        catch(SQLException|RuntimeException failure){try{c.close();}catch(SQLException close){failure.addSuppressed(close);}throw failure;}
    }
    boolean maskedLogin(Throwable failure){
        return JdbcConnections.maskedDatabaseLogin(settings.driver,failure);
    }
    boolean databaseRetry(){
        return JdbcConnections.retryDatabaseLogin(settings.driver,settings.url,settings.username,settings.password);
    }
    private JdbcSqlTarget.FreshReceiptLayout freshReceiptLayout() {
        return ReceiptMigrations.profile(settings.productId()) == null || sqlTarget == null ? null : sqlTarget.freshReceiptLayout();
    }
    private boolean usesSessionWriter(){return sessionWriter != null;}
    private boolean usesConnectedDatabase(){return sqlTarget!=null&&sqlTarget.usesConnectedDatabase();}
    private boolean nativeBaseline(){return sqlTarget!=null&&sqlTarget.supportsLockedBaseline();}
    public static void validateNativeTable(JdbcSqlTarget target, TableSchema table, TargetProduct product, UniquePolicy policy) {
        if (target == null || !target.hasTableValidation()) return;
        target.validateTable(table,plannedIndexes(IndexPolicy.plan(table,product,policy)));
    }

    private static List<JdbcSqlTarget.PlannedIndex> plannedIndexes(List<IndexPolicy.Decision> indexes) {
        return indexes.stream()
                .map(index -> new JdbcSqlTarget.PlannedIndex(index.columns,index.unique,index.action))
                .toList();
    }
    private boolean shouldCreate(Connection c,String schema,String table)throws SQLException{if(sqlTarget!=null)return !sqlTarget.tableExists(c,schema,table);return sessionWriter==null||!sessionWriter.tableExists(c,schema,table);}
    private boolean catalogNamespace(){return legacyWriter!=null;}
    private String tableStorage(String collation){return legacyWriter==null?"":legacyWriter.tableStorage(collation);}
    private String payloadType() {
        if (legacyWriter != null) return legacyWriter.payloadType();
        var storage = EmbeddedStorage.target(settings.productId());
        return storage == null ? "TEXT" : storage.textType();
    }
    private String q(String name){
        if(legacyWriter!=null)return legacyWriter.quote(name);
        if(name==null||name.isEmpty()||name.indexOf('\0')>=0||name.getBytes(StandardCharsets.UTF_8).length>63)throw new IllegalArgumentException("TARGET_IDENTIFIER_INVALID");
        return "\""+name.replace("\"","\"\"")+"\"";
    }
    private static void requireMppOwnershipLayout(Connection connection, String schema, String product) throws SQLException {
        var profile = AnalyticalJdbcProfile.mpp(product);
        TargetOwnership.requireCatalogLayout(connection, schema, profile.ownershipRowSecuritySql());
    }

    static String metadataName(Settings settings, String name) {
        var dialect = JdbcTargets.dialect(settings.product, settings.jdbcPolicy);
        if (dialect != null) return dialect.receiptTableName(name);
        var compatibility = JdbcTargets.compatibilityReceiptLayout(settings.product, settings.productId(), null);
        if (compatibility != null) return compatibility.names().currentReceiptPrefix() + name;
        var sqlTarget = JdbcVendorProfiles.sqlTarget(settings.productId());
        if (sqlTarget != null) return sqlTarget.receiptTableName(name);
        var migration = ProductTargetObjectMigrations.find(settings.productId());
        var nativeName = migration == null ? null : migration.receiptTableName(name);
        return nativeName == null ? "rm3_sink_" + name : nativeName;
    }
    private String metadataName(String name) {
        if (certifiedLayout!=null || newReceiptLayout) return "rm_sink_"+name;
        if (sqlReceiptNames!=null) return sqlReceiptNames.receiptName(name);
        if (nativeReceiptLayout!=null) return nativeReceiptLayout.receiptName(name);
        if (sessionReceiptLayout!=null) return sessionReceiptLayout.receiptName(name);
        return legacyReceipt != null ? legacyReceipt.layout().names().currentReceiptPrefix() + name : metadataName(settings, name);
    }
    private String metadata(String name){return q(settings.metadataSchema)+"."+q(metadataName(name));}

    private String ownershipTable() {
        if (sqlReceiptNames!=null) return sqlReceiptNames.owner();
        if (nativeReceiptLayout!=null) return nativeReceiptLayout.ownershipTable();
        if (sessionReceiptLayout!=null) return sessionReceiptLayout.owner();
        if (dialect != null) return dialect.ownershipTable();
        if (certifiedLayout!=null || newReceiptLayout) return TargetOwnership.CURRENT_TABLE;
        if (sqlTarget != null) return sqlTarget.ownershipTable();
        return usesCompatibleReceiptLayout() || JdbcTargets.legacyExistingStructure(settings.product, settings.productId())
                || settings.product.legacyCatalogVariant()
                ? TargetOwnership.CURRENT_TABLE : TargetOwnership.TABLE;
    }
    private boolean usesCompatibleReceiptLayout() {
        return JdbcVendorProfiles.pgTarget(settings.productId()) != null
                || settings.product.mppCatalog() || legacyReceipt != null;
    }

    private boolean supportsRecoveryReceipts() {
        return receiptRecovery(settings.product,settings.productId(),dialect);
    }

    static boolean supportsRecoveryReceipts(Settings settings) {
        return receiptRecovery(settings.product,settings.productId(),JdbcTargets.dialect(settings.product,settings.jdbcPolicy));
    }

    private static boolean receiptRecovery(TargetProduct engine, String product, JdbcTargetDialect dialect) {
        var tables = JdbcTargets.legacyExistingTables(engine);
        return EmbeddedStorage.target(product) != null || tables != null && tables.supportsRecoveryReceipts(product)
                || dialect != null && dialect.supportsRecoveryReceipts();
    }

    private JdbcTargetMaintenance nativeMaintenance() {
        var maintenance = JdbcTargets.maintenance(settings.product, settings.jdbcPolicy);
        if (maintenance == null) throw new IllegalStateException("JDBC_TARGET_MAINTENANCE_UNSUPPORTED");
        return maintenance;
    }

    JdbcTargetSchemaChanges nativeSchemaChanges() {
        if (dialect == null) throw new IllegalStateException("JDBC_TARGET_SCHEMA_CHANGES_UNSUPPORTED");
        return dialect.schemaChanges();
    }

    private boolean supportsNativeMaintenance() {
        return JdbcTargets.maintenance(settings.product, settings.jdbcPolicy) != null;
    }
    private boolean usesNativeCompatibilityCatalog(){
        var vendor = JdbcVendorProfiles.pgTarget(settings.productId());
        return legacyReceipt != null || vendor != null && vendor.compatibleBusinessCatalog();
    }
    boolean retryableTargetFailure(Throwable failure) {
        return sessionWriter!=null&&sessionWriter.retryable(failure);
    }
    private void requireCurrentLayout(Connection connection) throws SQLException {
        if (certifiedLayout!=null) new ReceiptLayoutCertificate(settings.productId()).requireExactCurrent(connection,certifiedLayout.sealed());
        else if (freshReceiptLayout() != null) {
            if (newReceiptLayout!=sqlTarget.freshReceiptLayout().select(connection,settings.metadataSchema,settings.receiptIdentity(),routing.namespaces()))
                throw new IllegalStateException(ReceiptMigrations.profile(settings.productId()).layoutReviewRequired());
        }
        else if (sqlReceiptNames!=null) sqlTarget.requireReceiptNames(connection,settings.receiptIdentity(),sqlReceiptNames);
        else if (nativeReceiptLayout!=null) nativeReceiptLayout=nativeReceiptLayout.requireCurrent(connection,settings.receiptScope());
        else if (sessionReceiptLayout!=null) {
            if (!observeSessionLayout(connection,settings,false).equals(sessionReceiptLayout))
                throw new IllegalStateException(sessionWriter.receiptLayoutChanged());
        }
        else if (settings.jdbcPolicy != null)
            settings.jdbcPolicy.entry().provider().checkReceiptLayout(connection, settings.metadataSchema);
        else requireCurrentLayout(connection,settings.product,settings.productId(),settings.metadataSchema,routing.namespaces(),legacyReceipt);
    }
    private static JdbcSqlTarget.ReceiptNames observeSessionLayout(Connection connection, Settings settings,
                                                                      boolean existingOnly) throws SQLException {
        var writer = JdbcTargets.sessionWriter(settings.product, settings.productId());
        return writer.selectReceiptNames(connection, settings.metadataSchema, settings.routing().namespaces(),
                settings.receiptIdentity(), existingOnly);
    }
    public static void requireLegacyBaseline(Connection connection, String product)throws SQLException{
        if(JdbcTargets.selectedLegacyReceipt(connection,product)==null)throw legacyBaselineRequired(product);
    }

    private static IllegalArgumentException legacyBaselineRequired(String product){
        var profile = JdbcTargets.legacyReceipt(product);
        return new IllegalArgumentException(profile == null ? "JDBC_LEGACY_RECEIPT_PROVIDER_NOT_INSTALLED" : profile.baselineMismatchCode());
    }

    /** Read the same physical receipt layout that the Worker would use before it initializes a target. */
    public static void checkReceiptLayout(Connection connection, TargetProduct product, String metadata,
                                          TableRouting routing) throws SQLException {
        checkReceiptLayout(connection, product, product == null ? null : product.wireId(), metadata, routing);
    }

    private static void checkReceiptLayout(Connection connection, TargetProduct product, String productId, String metadata,
                                           TableRouting routing) throws SQLException {
        var endpoint = JdbcEndpointProfiles.target(product, productId);
        if (endpoint != null) endpoint.inspect(connection, io.github.rivomesh.api.JdbcEndpointProfile.Purpose.WRITE);
        var compatibleReceipt = JdbcTargets.selectedLegacyReceipt(connection, productId);
        requireCurrentLayout(connection,product,productId,metadata,routing.namespaces(),compatibleReceipt);
    }
    public static void checkReceiptLayout(Connection connection, Settings settings) throws SQLException {
        if (ReceiptMigrations.profile(settings.productId()) != null) {
            var destinations=settings.routing().namespaces();
            if (new ReceiptLayoutCertificate(settings.productId()).writerLayout(connection,settings,destinations)==null)
                JdbcVendorProfiles.require(settings.productId()).sqlTarget().freshReceiptLayout()
                        .select(connection,settings.metadataSchema,settings.receiptIdentity(),destinations);
            return;
        }
        var sqlTarget = JdbcVendorProfiles.sqlTarget(settings.productId());
        if (sqlTarget != null && sqlTarget.selectReceiptNames(connection,settings.receiptIdentity()) != null) return;
        if (JdbcTargets.sessionWriter(settings.product, settings.productId()) != null) {
            observeSessionLayout(connection,settings,false);
            return;
        }
        var receiptProfile = JdbcTargets.nativeReceipt(settings.productId());
        if (receiptProfile != null && JdbcTargets.selectedLegacyReceipt(connection, settings.productId()) == null) {
            receiptProfile.select(connection, settings.receiptScope());
            return;
        }
        if (settings.jdbcPolicy != null) {
            settings.jdbcPolicy.entry().provider().checkReceiptLayout(connection, settings.metadataSchema);
            return;
        }
        checkReceiptLayout(connection,settings.product,settings.productId(),settings.metadataSchema,settings.routing());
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
                sink.validateShape(connection, table, null, settings.existingForeignKeys);
            }
        }
    }

    private static void requireCurrentLayout(Connection connection, TargetProduct product, String productId, String metadata,
                                             Set<String> namespaces, io.github.rivomesh.api.JdbcTargetProvider.LegacyReceiptProfile compatibleReceipt) throws SQLException {
        var provider = product == null ? null : JdbcTargets.find(product.wireId());
        var dialect = JdbcTargets.dialect(product, null);
        var migration = ProductTargetObjectMigrations.find(productId);
        var writer = JdbcTargets.sessionWriter(product, productId);
        var compatibility = JdbcTargets.compatibilityReceiptLayout(product, productId, compatibleReceipt);
        if (provider != null && dialect != null) {
            provider.provider().checkReceiptLayout(connection, metadata);
            for (String schema : namespaces) dialect.checkOwnershipLayout(connection, schema);
        } else if (compatibility != null) {
            var nativeProfile = JdbcVendorProfiles.pgTarget(productId);
            compatibility.requireCurrentLayout(connection,metadata);
            for (String schema : namespaces) {
                if (product.mppCatalog()) requireMppOwnershipLayout(connection, schema, productId);
                else TargetOwnership.requireCatalogLayout(connection,schema,compatibleReceipt != null || nativeProfile != null && nativeProfile.compatibleBusinessCatalog());
            }
        } else if (writer != null) {
            writer.selectReceiptNames(connection,metadata,namespaces,null,false);
        } else if (migration != null) {
            migration.requireCurrentLayout(connection,metadata,namespaces);
        } else if (ReceiptMigrations.profile(productId) != null) {
            JdbcVendorProfiles.require(productId).sqlTarget().freshReceiptLayout().checkLegacyLayout(connection,metadata,namespaces);
        } else {
            var sqlTarget = JdbcVendorProfiles.sqlTarget(productId);
            if (sqlTarget != null) sqlTarget.requireCurrentReceiptNames(connection);
        }
    }
    void createUnclaimedOwnership(Connection connection, String schema) throws SQLException {
        if (dialect == null) throw new IllegalStateException("ADOPTION_TARGET_PROFILE_UNSUPPORTED");
        dialect.createUnclaimedOwnership(connection, schema);
    }

    private void initializeOwnership(Connection connection, String schema, boolean avoidRedundantDdl) throws SQLException {
        if (bootstrap != null) {
            dialect.ensureOwnership(connection, schema);
        } else {
            requireCurrentOwnership(connection, schema);
            TargetOwnership.initialize(connection, schema, avoidRedundantDdl, ownershipTable(), legacyWriter);
        }
    }

    private void requireCurrentOwnership(Connection connection,String schema)throws SQLException{
        var migration=ProductTargetObjectMigrations.find(settings.productId());
        if(dialect!=null)dialect.checkOwnershipLayout(connection,schema);
        else if(settings.product.mppCatalog())requireMppOwnershipLayout(connection, schema, settings.productId());
        else if(usesCompatibleReceiptLayout())TargetOwnership.requireCatalogLayout(connection,schema,usesNativeCompatibilityCatalog());
        else if(migration!=null)migration.requireCurrentOwnership(connection,schema);
        else if(sqlReceiptNames!=null)sqlTarget.requireReceiptNames(connection,settings.receiptIdentity(),sqlReceiptNames);
        else if(nativeReceiptLayout!=null)nativeReceiptLayout.requireOwnership(connection,schema);
        else if(sessionReceiptLayout!=null)sessionWriter.verifyOwnership(connection,schema,sessionReceiptLayout);
        else if (freshReceiptLayout() != null) {
            if (newReceiptLayout || certifiedLayout==null) sqlTarget.freshReceiptLayout().checkOwnership(connection,schema,newReceiptLayout);
            else if (!certifiedLayout.sealed().plan().scope().businessSchema().equals(schema))
                throw new IllegalStateException(ReceiptMigrations.profile(settings.productId()).code("CERTIFICATE_SCOPE_MISMATCH"));
        }
    }
    private TableRouting.Destination route(TableSchema table){
        TableRouting.Destination destination=routing.resolve(table);
        if(destination==null)throw new IllegalArgumentException("DATABASE_MAPPING_MISSING");
        return destination;
    }
    String destination(TableSchema table){return route(table).namespace();}
    String targetName(TableSchema table){return route(table).table();}
    String table(TableSchema table){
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
            // Roll back explicitly before the caller closes the connection.
            try { c.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            throw failure;
        }
    }

    private void ddl(Connection c,String query)throws SQLException{
        if(sqlTarget!=null)query=sqlTarget.createSql(query);
        try(Statement st=c.createStatement()){st.execute(query);}
        catch(SQLException e){if(sqlTarget!=null&&sqlTarget.retryCreate(e,query))throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY","40001",e);if(Arrays.asList("42P06","42P07","42710","23505").contains(e.getSQLState())){if(c.getAutoCommit())return;throw new SQLTransactionRollbackException("TARGET_CATALOG_RETRY","40001",e);}throw e;}
    }
    private void createNamespace(Connection c,String name)throws SQLException{
        if (bootstrap != null) {
            bootstrap.createNamespace(c, name);
            return;
        }
        if(sqlTarget!=null){
            if(!sqlTarget.schemaExists(c,name))ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(legacyBusinessCatalog!=null){
            if(!legacyBusinessCatalog.namespaceExists(c,name))ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(settings.product.mppCatalog()){
            if (!io.github.rivomesh.PgCompatibleJournalDialect.INSTANCE.namespaceExists(c, name))
                ddl(c,"CREATE SCHEMA "+q(name));
            return;
        }
        if(sessionWriter!=null&&sessionWriter.databaseExists(c,name))return;
        ddl(c,legacyWriter==null?"CREATE SCHEMA IF NOT EXISTS "+q(name):legacyWriter.createNamespace(q(name)));
    }
    private void initialize()throws Exception{
        try(Connection c=connect()){
            createMetadata(c);
            c.setAutoCommit(false);
            try{sql(c,"INSERT INTO "+metadata("job")+" (pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq) VALUES (?,?,?,?,0,0)",settings.pipelineId,settings.id,settings.fingerprint,settings.generation);c.commit();}
            catch(SQLException e){c.rollback();if(!"23505".equals(e.getSQLState())&&!JdbcTargets.legacyDuplicateKey(e)&&!(sqlTarget!=null&&sqlTarget.duplicateKey(e))
                    && !(dialect != null && dialect.possibleReceiptConflict(e)))throw e;}
            locked(c,null);c.rollback();
        }
    }
    void createMetadata(Connection c)throws Exception{
        requireCurrentLayout(c);
        createNamespace(c,settings.metadataSchema);
        if (bootstrap != null) {
            bootstrap.createCheckpointTables(c, settings.metadataSchema);
        } else {
            if(shouldCreate(c,settings.metadataSchema,metadataName("job")))ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("job")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch "+receiptLong()+" NOT NULL,stream_seq "+receiptLong()+" NOT NULL,transaction_id "+(sqlTarget==null?"VARCHAR(512)":sqlTarget.receiptTransactionIdType())+",transaction_hash VARCHAR(64)"+(newReceiptLayout?sqlTarget.freshReceiptLayout().originColumn():"")+",PRIMARY KEY(pipeline_id,subscription_id))"+tableStorage(null));
            if(shouldCreate(c,settings.metadataSchema,metadataName("table")))ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("table")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),snapshot_state VARCHAR(16),next_part INTEGER NOT NULL,row_count "+receiptLong()+" NOT NULL,last_part_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id))"+tableStorage(null));
        }
        validateMetadata(c);
    }
    private String receiptLong(){return sqlTarget==null?"BIGINT":sqlTarget.receiptIntegerType();}
    private void validateMetadata(Connection c)throws SQLException{
            if(sqlTarget!=null){
                sqlTarget.requireControlTable(c,settings.metadataSchema,metadataName("job"),List.of("pipeline_id","subscription_id"));
                sqlTarget.requireControlTable(c,settings.metadataSchema,metadataName("table"),List.of("pipeline_id","subscription_id","table_id"));
            }
            if(legacyWriter!=null)legacyWriter.requireTransactionalReceipts(c,settings.metadataSchema,
                    List.of(metadataName("job"),metadataName("table")),"SINK_METADATA_ENGINE_NOT_TRANSACTIONAL");
    }
    static JdbcSink forSkipRecovery(Settings settings)throws Exception{
        if (!supportsRecoveryReceipts(settings)) throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
        return new JdbcSink(settings,OpenMode.RECOVERY);
    }
    private int skipColumns(Connection c,boolean incompleteRecovery)throws SQLException{
        Set<String> found=skipColumnNames(c);if(found.size()==1&&!incompleteRecovery)throw new IllegalStateException("SINK_RECOVERY_METADATA_INCOMPLETE");return found.size();
    }
    private Set<String> skipColumnNames(Connection c)throws SQLException{
        Set<String> found=new HashSet<>();
        if(!supportsRecoveryReceipts())return found;
        boolean lower=catalogNamespace()&&c.getMetaData().storesLowerCaseIdentifiers();
        try(ResultSet columns=c.getMetaData().getColumns(catalogNamespace()?settings.metadataSchema:c.getCatalog(),catalogNamespace()?null:settings.metadataSchema,metadataName("job"),null)){
            while(columns.next()){
                String schema=columns.getString(catalogNamespace()?"TABLE_CAT":"TABLE_SCHEM"),table=columns.getString("TABLE_NAME"),name=columns.getString("COLUMN_NAME");
                if(!(lower?settings.metadataSchema.equalsIgnoreCase(schema):settings.metadataSchema.equals(schema))||!(lower?metadataName("job").equalsIgnoreCase(table):metadataName("job").equals(table)))continue;
                if(Arrays.asList("skip_operation","skip_hash").contains(name))found.add(name);
            }
        }return found;
    }
    private String lockedTable(String table){return sqlTarget==null?table:sqlTarget.lockedTable(table);}
    private String forUpdate(){return sqlTarget==null?" FOR UPDATE":sqlTarget.updateLock();}
    Checkpoint locked(Connection c,Long epoch)throws Exception{
        return readCheckpoint(c,epoch,true);
    }
    private Checkpoint readCheckpoint(Connection c,Long epoch,boolean lock)throws Exception{
        // Retain an exclusive row lock after closing the native read cursor.
        if(lock&&sqlTarget!=null&&sqlTarget.updateReceiptBeforeLock()&&sql(c,"UPDATE "+metadata("job")+" SET epoch=epoch WHERE pipeline_id=? AND subscription_id=?",
                settings.pipelineId,settings.id)!=1)throw new IllegalStateException("SINK_IDENTITY_MISMATCH");
        String job=metadata("job");
        try(PreparedStatement p=c.prepareStatement("SELECT fingerprint,generation,epoch,stream_seq,transaction_id,transaction_hash"+(skipAware?","+q("skip_operation")+","+q("skip_hash"):"")+" FROM "+(lock?lockedTable(job):job)+" WHERE pipeline_id=? AND subscription_id=?"+(lock?forUpdate():""))){
            p.setString(1,settings.pipelineId);p.setString(2,settings.id);try(ResultSet rs=p.executeQuery()){
                if(!rs.next()||!settings.fingerprint.equals(rs.getString(1))||!settings.generation.equals(rs.getString(2)))throw new IllegalStateException("SINK_IDENTITY_MISMATCH");
                Checkpoint checkpoint=new Checkpoint();checkpoint.epoch=rs.getLong(3);checkpoint.sequence=rs.getLong(4);checkpoint.transactionId=rs.getString(5);checkpoint.transactionHash=rs.getString(6);
                if(skipAware){
                    checkpoint.skipOperation=rs.getString(7);checkpoint.skipHash=rs.getString(8);
                    requireValidSkipCheckpoint(checkpoint.skipOperation,checkpoint.skipHash);
                }
                if(epoch!=null&&checkpoint.epoch!=epoch)throw new IllegalStateException("SINK_FENCED");return checkpoint;
            }
        }
    }
    private static void requireValidSkipCheckpoint(String operation, String hash) {
        if ((operation == null) != (hash == null) || operation != null
                && (!operation.matches("[A-Za-z0-9_-]{8,128}") || !io.github.rivomesh.recovery.FailureEvidence.hash(hash)))
            throw new IllegalStateException("SINK_SKIP_CHECKPOINT_INVALID");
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

    public static Checkpoint readExistingCheckpoint(Settings settings) throws Exception {
        return readExistingReceipts(settings,List.of(),new HashMap<>());
    }

    static Map<String,SnapshotCheckpoint> readSnapshotReceipts(Settings settings,List<TableSchema> tables) throws Exception {
        var receipts = new TreeMap<String,SnapshotCheckpoint>();
        readExistingReceipts(settings,tables,receipts);
        return receipts;
    }

    private static Checkpoint readExistingReceipts(Settings settings,List<TableSchema> tables,
                                                    Map<String,SnapshotCheckpoint> receipts) throws Exception {
        var dialect = JdbcTargets.dialect(settings.product, settings.jdbcPolicy);
        if (dialect == null) throw new IllegalArgumentException("SINK_PRODUCT_MISMATCH");
        try (var sink = new JdbcSink(settings, OpenMode.DETACHED);
             var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password,
                     dialect.checkpointConnectionProperties());
             var guard = new RepairConnectionGuard(connection, 5000)) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            sink.requireCurrentLayout(connection);
            sink.skipAware = sink.skipColumns(connection, false) == 2;
            Checkpoint checkpoint = sink.readCheckpoint(connection, null, false);
            for (var table : tables) receipts.put(table.id,sink.snapshotCheckpoint(connection,table,false));
            guard.verify();
            connection.rollback();
            return checkpoint;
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

    static void requireConsistentTargetCut(Settings settings, Connection connection, List<TableSchema> tables,
                                         Map<String,Journal.SnapshotState> snapshots,
                                         long sequence, long maximumEpoch, boolean lock) throws Exception {
        try (var sink = new JdbcSink(settings, OpenMode.DETACHED)) {
            if (sink.dialect == null || !sink.dialect.matchesSharedDdlServer(connection))
                throw new IllegalStateException(DatabaseSources.defaultV1Error("schemaReview", "JDBC_SCHEMA_RECOVERY_UNSUPPORTED"));
            var receipts = sink.nativeMaintenance().cutReceipts();
            var scope = new JdbcTargetMaintenance.CutReceipts.Scope(
                    settings.metadataSchema, settings.pipelineId, settings.id);
            var receipt = receipts.checkpoint(connection, scope, lock);
            if (receipt == null || !settings.fingerprint.equals(receipt.fingerprint())
                    || !settings.generation.equals(receipt.generation()))
                throw new IllegalStateException("SINK_IDENTITY_MISMATCH");
            requireValidSkipCheckpoint(receipt.skipOperation(), receipt.skipHash());
            if (receipt.skipOperation() != null) throw new IllegalStateException("TARGET_ADDITION_GAP_REQUIRES_PLAN");
            requireWriterCheckpoint(receipt.epoch(), receipt.sequence(), receipt.transactionId(), receipt.transactionHash(),
                    maximumEpoch, sequence);
            for (var table : tables) {
                TargetOwnership.verify(connection, sink.destination(table), sink.targetName(table), settings.pipelineId,
                        settings.id, settings.generation, sink.ownershipTable());
                var actual = receipts.snapshot(connection, scope, table.id, lock);
                if (actual == null) throw new IllegalStateException("SINK_SCHEMA_NOT_PREPARED");
                if (actual.schemaVersion() != table.version || !Codec.sha256(Codec.encode(table)).equals(actual.schemaHash()))
                    throw new IllegalStateException("SINK_SCHEMA_MIGRATION_REQUIRED");
                sink.requireWriterSnapshot(connection, table, snapshots.get(table.id), actual.state(), actual.snapshotId(),
                        actual.nextPart(), actual.rows());
            }
        }
    }

    private void requireWriterCut(Connection c, Checkpoint checkpoint, long maximumEpoch, long sequence,
                                  List<TableSchema> tables, Map<String,Journal.SnapshotState> expected) throws Exception {
        requireWriterCheckpoint(checkpoint.epoch, checkpoint.sequence, checkpoint.transactionId,
                checkpoint.transactionHash, maximumEpoch, sequence);
        for (var table : tables) {
            var actual = snapshotCheckpoint(c, table);
            requireWriterSnapshot(c, table, expected.get(table.id), actual.state, actual.snapshotId,
                    actual.nextPart, actual.rows);
        }
    }

    private static void requireWriterCheckpoint(long recordedEpoch, long recordedSequence, String transactionId,
                                                String transactionHash, long maximumEpoch, long sequence) {
        boolean validReceipt = sequence == 0 ? transactionId == null && transactionHash == null
                : transactionId != null && io.github.rivomesh.recovery.FailureEvidence.hash(transactionHash);
        if (recordedEpoch < 1 || recordedEpoch > maximumEpoch || sequence != recordedSequence || !validReceipt)
            throw new IllegalStateException("WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED");
    }

    private void requireWriterSnapshot(Connection c, TableSchema table, Journal.SnapshotState expected,
                                       String state, String snapshotId, int nextPart, long rows) throws Exception {
        if (!"COMPLETE".equals(state) || !expected.snapshotId.equals(snapshotId)
                || expected.nextPart != nextPart || expected.rows != rows)
            throw new IllegalStateException("WRITER_ASSIGNMENT_TARGET_SNAPSHOT_CHANGED");
        validateShape(c, table);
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
        if(!supportsRecoveryReceipts())throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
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
            if(!receiptExists)ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("skip")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,operation_id VARCHAR(128) NOT NULL,stream_seq BIGINT NOT NULL,plan_hash VARCHAR(64) NOT NULL,payload_hash VARCHAR(64) NOT NULL,payload "+payloadType()+" NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,operation_id),UNIQUE(pipeline_id,subscription_id,stream_seq))"+tableStorage(null));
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
        if(legacyWriter!=null)legacyWriter.requireTransactionalTable(c,settings.metadataSchema,metadataName("skip"),"SINK_SKIP_METADATA_NOT_TRANSACTIONAL");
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
            if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");validateShape(c,table);RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),targetName(table));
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
        return new JdbcTargetRead(connect(),table,settings.product,settings.productId(),dialect,validationSql(table),maximumRowBytes,maximumMillis,c->{
            Checkpoint actual=locked(c,checkpoint.epoch);
            if(actual.sequence!=checkpoint.sequence||!Objects.equals(actual.transactionId,checkpoint.transactionId)||!Objects.equals(actual.transactionHash,checkpoint.transactionHash))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
            if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");validateShape(c,table);
        });
    }
    String validationSql(TableSchema table) {
        List<String> columns = new ArrayList<>();
        for (TableSchema.Column column : table.columns) {
            String identifier = q(column.name);
            String projection = dialect == null ? null : dialect.comparisonProjection(column, identifier);
            columns.add(projection == null ? comparisonFallback(column, identifier) : projection);
        }
        if (table.keyless()) columns.add(q(ROW_ID));
        return "SELECT " + String.join(",", columns) + " FROM " + table(table);
    }

    private String comparisonFallback(TableSchema.Column column, String identifier) {
        if (column.type != TableSchema.Type.TIME) return identifier;
        var storage = EmbeddedStorage.target(settings.productId());
        if (storage != null) return storage.targetClockProjection(identifier);
        if (legacyWriter != null) return legacyWriter.clockProjection(identifier);
        String seconds = sqlTarget == null ? "EXTRACT(EPOCH FROM " + identifier + ")"
                : sqlTarget.timeComparisonSeconds(identifier);
        return "CAST(CAST(" + seconds + " AS NUMERIC(20,6))*1000000 AS NUMERIC(20,0))";
    }

    private boolean compensationStorageExists(Connection c)throws SQLException {
        try (ResultSet tables = c.getMetaData().getTables(catalogNamespace() ? settings.metadataSchema : c.getCatalog(),
                catalogNamespace() ? null : settings.metadataSchema, metadataName("compensation"), new String[]{"TABLE"})) {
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
                        + "payload " + payloadType()
                        + " NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,operation_id))"
                        + tableStorage(null));
            }
            guard.verify();
        }
    }

    private void boundRecoveryLocks(Connection c)throws SQLException {
        // A disconnected JDBC client can leave a backend waiting on a lock.
        // Let the engine release its transaction before the client-side guard expires.
        if(dialect!=null)dialect.boundRecoveryLocks(c);
        else if (legacyWriter != null && legacyWriter.existingTables() != null)
            legacyWriter.existingTables().boundRecoveryLocks(c, settings.productId());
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
                    bind(read, parameter++, row.table, row.table.columns.get(column), row.key.get(column));
                }
            }
            try (ResultSet result = read.executeQuery()) {
                if (!result.next()) return null;
                TargetRead.Row actual = JdbcTargetRead.readRow(result, row.table, settings.product, settings.productId(), dialect, row.edit==null?4*1024*1024:512*1024, guard::verify);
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
            if (catalogNamespace()) c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            boundRecoveryLocks(c);
            Checkpoint checkpoint = locked(c, null);
            if (approvedHash != null) {
                Map<String,Object> prior = compensationReceipt(c, operation, requestHash);
                if (prior != null) return prior;
                RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,settings.metadataSchema,metadataName("compensation"));
                if (legacyWriter != null) legacyWriter.requireTransactionalTable(c, settings.metadataSchema,
                        metadataName("compensation"), "COMPENSATION_RECEIPT_ENGINE_INVALID");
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
                    RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),targetName(table));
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
    String type(TableSchema.Column col){
        return TargetConversion.column(settings.product,settings.productId(),col,settings.jdbcPolicy).requireType();
    }
    private String type(TableSchema table, TableSchema.Column col){
        var nativeType = preservedType(table, col);
        return nativeType == null ? type(col) : nativeType.declaration();
    }
    private JdbcTargetPairing.NativeType preservedType(TableSchema table, TableSchema.Column column) {
        return TargetConversion.nativeType(settings.preserveNativeTypes, settings.nativeTypeProfile,
                settings.sourceProduct, settings.productId(), table, column);
    }
    static String columnType(TargetProduct product,TableSchema.Column col){
        return columnType(product, col, JdbcTargets.dialect(product, null));
    }
    static String columnType(TargetProduct product,TableSchema.Column col,JdbcTargetDialect dialect){
        if (dialect != null) {
            String nativeType = dialect.nativeColumnType(col);
            if (nativeType != null) return nativeType;
        }
        var writer = JdbcTargets.legacyWriter(product);
        if (writer != null) {
            String nativeType = writer.columnType(col);
            if (nativeType != null) return nativeType;
        }
        var storage = EmbeddedStorage.target(product.wireId());
        if (storage != null) {
            String nativeType = storage.targetColumnType(col);
            if (nativeType != null) return nativeType;
        }
        switch(col.type){
            case BOOLEAN:return "BOOLEAN";
            case INT64:return "BIGINT";
            case UINT64:return "DECIMAL(20,0)";
            case DECIMAL:if(col.precision<1||col.precision>1000||col.scale<0||col.scale>col.precision)throw new IllegalArgumentException("DECIMAL_RANGE_INVALID");return "DECIMAL("+col.precision+","+col.scale+")";
            case FLOAT32:return "REAL";
            case FLOAT64:return "DOUBLE PRECISION";
            case BYTES:case GEOMETRY:
                return "BYTEA";
            case STRING:
                var mapping = legacyColumn(product.wireId(), col);
                if (mapping != null) return mapping.declaration();
                var catalog = JdbcTargets.legacyBusinessCatalog(product.wireId());
                String declaration = catalog == null ? null : catalog.stringDeclaration(col);
                if (declaration != null) return declaration;
                if(col.length>0&&col.length<=4000)return "VARCHAR("+col.length+")";return "TEXT";
            case DATE:return "DATE";
            case DATETIME:case TIMESTAMP:return "TIMESTAMP(6)";
            case TIME:return "INTERVAL";
            case JSON:return "JSONB";
            default:throw new IllegalArgumentException("TARGET_TYPE_UNSUPPORTED");
        }
    }
    private static io.github.rivomesh.api.JdbcTargetProvider.LegacyReceiptProfile.ColumnMapping legacyColumn(
            String product, TableSchema.Column column) {
        var profile = JdbcTargets.legacyReceipt(product);
        return profile == null ? null : profile.columnMapping(column);
    }

    private io.github.rivomesh.api.ConversionPlan conversion(TableSchema table){
        var destination=route(table);
        if(TargetOwnership.reserved(destination.table()))throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        return TargetConversion.plan(settings.id,settings.product,settings.productId(),settings.uniquePolicy,routing,table,
                destination,settings.jdbcPolicy,null,null,settings.preserveNativeTypes,settings.nativeTypeProfile,settings.sourceProduct);
    }

    private String columnDefinitions(TableSchema table,io.github.rivomesh.api.ConversionPlan plan,
                                     JdbcTargetPairing.PhysicalTable physical){
        List<String> definitions=new ArrayList<>();
        var pairing = JdbcTargetPairings.find(table.sourceEngine, settings.productId());
        for(int i=0;i<plan.columns().size();i++){
            var column=plan.columns().get(i);
            if(column.destination().equalsIgnoreCase(ROW_ID))throw new IllegalArgumentException("RESERVED_IDENTITY_COLUMN");
            String collation = pairing == null ? "" : pairing.columnCollation(table, table.columns.get(i));
            definitions.add(q(column.destination())+" "+column.requireType()+collation+(column.nullable()?"":" NOT NULL")
                    +(physical==null?"":physical.columnSuffix(column.destination())));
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
        if(routing.shards(table)!=null)return JdbcHashShards.exists(settings.productId(),c,route(table));
        if(sqlTarget!=null)return sqlTarget.tableExists(c,destination(table),targetName(table));
        if (sessionWriter != null) return sessionWriter.tableExists(c,destination(table),targetName(table));
        DatabaseMetaData m=c.getMetaData();try(ResultSet rs=m.getTables(catalogNamespace()?destination(table):c.getCatalog(),catalogNamespace()?null:destination(table),targetName(table),new String[]{"TABLE"})){while(rs.next())if(targetName(table).equals(rs.getString("TABLE_NAME")))return true;return false;}
    }
    void validateShape(Connection c,TableSchema table)throws Exception{
        validateShape(c,table,null);
    }
    void validateShape(Connection c,TableSchema table,String verifiedWriterTrigger)throws Exception{
        validateShape(c,table,verifiedWriterTrigger,false);
    }
    private void validateShape(Connection c,TableSchema table,String verifiedWriterTrigger,boolean foreignKeyProfile)throws Exception{
        var pairing = JdbcTargetPairings.find(table.sourceEngine, settings.productId());
        if(verifiedWriterTrigger!=null&&!supportsNativeMaintenance())throw new IllegalArgumentException("TARGET_WRITER_PROFILE_UNSUPPORTED");
        // A zero-row select validates exact quoted names and order without loading data.
        try(Statement st=c.createStatement();ResultSet rs=st.executeQuery("SELECT * FROM "+table(table)+" WHERE 1=0")){
            ResultSetMetaData m=rs.getMetaData();if(m.getColumnCount()!=table.columns.size()+(table.keyless()?1:0))throw new IllegalStateException("TARGET_COLUMN_COUNT_MISMATCH");
            for(int i=0;i<table.columns.size();i++){
                TableSchema.Column col=table.columns.get(i);if(!col.name.equals(m.getColumnName(i+1)))throw new IllegalStateException("TARGET_COLUMN_ORDER_MISMATCH");
                if(col.nullable&&m.isNullable(i+1)==ResultSetMetaData.columnNoNulls)throw new IllegalStateException("TARGET_NULLABILITY_MISMATCH");
                int jdbc=m.getColumnType(i+1);String actual=m.getColumnTypeName(i+1).toLowerCase(Locale.ROOT);boolean matches;
                Boolean legacyMatch=legacyWriter==null?null:legacyWriter.matchesColumn(c,destination(table),targetName(table),col,jdbc,actual);
                if(legacyMatch==null&&legacyBusinessCatalog!=null)
                    legacyMatch=legacyBusinessCatalog.matchesColumn(col,jdbc,actual);
                var embeddedTarget = EmbeddedStorage.target(settings.productId());
                if (legacyMatch == null && embeddedTarget != null)
                    legacyMatch = embeddedTarget.targetColumnMatches(col, jdbc, actual);
                if(legacyMatch!=null)matches=legacyMatch;
                else switch(col.type){
                    case BOOLEAN:matches=jdbc==Types.BOOLEAN||jdbc==Types.BIT;break;
                    case INT64:matches=jdbc==Types.BIGINT;break;
                    case UINT64:case DECIMAL:matches=(jdbc==Types.DECIMAL||jdbc==Types.NUMERIC)&&m.getPrecision(i+1)>=(col.type==TableSchema.Type.UINT64?20:col.precision)&&m.getScale(i+1)==(col.type==TableSchema.Type.UINT64?0:col.scale);break;
                    case FLOAT32:matches=jdbc==Types.REAL||jdbc==Types.FLOAT;break;
                    case FLOAT64:matches=jdbc==Types.DOUBLE;break;
                    case STRING:
                        var mapping = legacyColumn(settings.productId(), col);
                        matches=mapping!=null ? mapping.matches(jdbc,actual)
                                :Arrays.asList(Types.VARCHAR,Types.LONGVARCHAR,Types.CLOB,Types.CHAR).contains(jdbc)
                                    &&(col.length<1?actual.contains("text")||jdbc==Types.CLOB||jdbc==Types.LONGVARCHAR
                                        :m.getPrecision(i+1)>=col.length||actual.contains("text"));
                        break;
                    case BYTES:case GEOMETRY:matches=Arrays.asList(Types.BINARY,Types.VARBINARY,Types.LONGVARBINARY,Types.BLOB).contains(jdbc);break;
                    case JSON:

                        matches=actual.equals("jsonb");
                        break;
                    case DATE:matches=jdbc==Types.DATE;break;
                    case DATETIME:case TIMESTAMP:
                        matches=jdbc==Types.TIMESTAMP&&m.getScale(i+1)>=6
                                &&(!CivilDateTime.isLegacySecondPrecision(col)||actual.equals("timestamp"));
                        break;
                    case TIME:
                        matches=actual.equals("interval");
                        break;
                    default:matches=false;
                }
                if(dialect!=null){
                    Boolean nativeMatch=dialect.nativeColumnMatches(col,jdbc,actual,m.getScale(i+1));
                    if(nativeMatch!=null)matches=nativeMatch;
                }
                if(sqlTarget!=null){
                    Boolean nativeMatch=sqlTarget.nativeColumnMatches(c,destination(table),targetName(table),col,m,i+1,actual);
                    if(nativeMatch!=null)matches=nativeMatch;
                }
                if (pairing != null) {
                    var nativeMatch = pairing.columnMatches(col, m, i + 1);
                    if (nativeMatch != null) matches = nativeMatch;
                }
                var preservedType = preservedType(table, col);
                if (preservedType != null) matches = preservedType.matches(m, i + 1);
                if(!matches)throw new IllegalStateException("TARGET_COLUMN_TYPE_MISMATCH",new IllegalStateException("column="+col.name+", expected="+(preservedType == null ? col.type : preservedType.declaration())+", actual="+actual+", jdbc="+jdbc+", precision="+m.getPrecision(i+1)+", scale="+m.getScale(i+1)));
                if (m.isAutoIncrement(i+1) && (settings.verifiedOutput==null
                        || !settings.nativePlan.physicalTable(settings.verifiedOutput,conversion(table)).identity(col.name)))
                    throw new IllegalStateException("TARGET_IDENTITY_COLUMN_REQUIRES_PLAN");
            }
            if(table.keyless()&&(!ROW_ID.equals(m.getColumnName(m.getColumnCount()))||m.getColumnType(m.getColumnCount())!=Types.VARCHAR||m.getPrecision(m.getColumnCount())<64))throw new IllegalStateException("TARGET_ROW_ID_MISMATCH");
        }
        if (settings.nativeTypeProfile != null) {
            var nativePairing = TargetConversion.nativePairing(settings.nativeTypeProfile, settings.sourceProduct,
                    settings.productId(), table);
            if (nativePairing != null)
                nativePairing.checkNativeTypes(settings.nativeTypeProfile, c, destination(table), targetName(table), table);
        }
        var catalog=sqlTarget==null?null:sqlTarget.tableCatalog(c,destination(table),targetName(table));
        if(catalog!=null){
            if(!catalog.primary().equals(keys(table)))
                throw new IllegalStateException("TARGET_PRIMARY_KEY_MISMATCH");
            return;
        }
        Map<Short,String> primary=new TreeMap<>();try(ResultSet rs=c.getMetaData().getPrimaryKeys(catalogNamespace()?destination(table):c.getCatalog(),catalogNamespace()?null:destination(table),targetName(table))){while(rs.next())primary.put(rs.getShort("KEY_SEQ"),rs.getString("COLUMN_NAME"));}
        if(!new ArrayList<>(primary.values()).equals(keys(table)))throw new IllegalStateException("TARGET_PRIMARY_KEY_MISMATCH");
        if(sqlTarget!=null&&sqlTarget.checkBusinessDependencies(c,destination(table),targetName(table)))return;
        if (pairing != null) pairing.checkTable(c, destination(table), targetName(table), table);
        if (dialect != null && dialect.checkBusinessDependencies(c,
                new JdbcTargetMaintenance.Relation(destination(table), targetName(table)),
                foreignKeyProfile, verifiedWriterTrigger)) return;
        if(legacyBusinessCatalog!=null){
            legacyBusinessCatalog.requireNoImportedKeys(c, destination(table), targetName(table));
        }else if(!foreignKeyProfile)try(ResultSet keys=c.getMetaData().getImportedKeys(
                catalogNamespace()?destination(table):c.getCatalog(),catalogNamespace()?null:destination(table),targetName(table))){
            if(keys.next())throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
        }
        if(sqlTarget!=null&&sqlTarget.checkBusinessTriggers(c,destination(table),targetName(table),verifiedWriterTrigger))return;
        if(EmbeddedStorage.target(settings.productId()) == null)try(PreparedStatement p=c.prepareStatement("SELECT 1 FROM information_schema.triggers WHERE event_object_schema=? AND event_object_table=?"+(verifiedWriterTrigger==null?"":" AND trigger_name<>?")+" LIMIT 1")){
            p.setString(1,destination(table));p.setString(2,targetName(table));if(verifiedWriterTrigger!=null)p.setString(3,verifiedWriterTrigger);
            try(ResultSet rs=p.executeQuery()){if(rs.next())throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");}
        }
        if(legacyWriter!=null)legacyWriter.requireTransactionalTable(c,destination(table),targetName(table),"TARGET_ENGINE_NOT_TRANSACTIONAL");
    }
    @Override public synchronized void prepare(long epoch,TableSchema table)throws Exception{
        table.validate();
        boolean reuse = settings.reuseBusinessStructure;
        if (reuse && ((dialect==null||!dialect.supportsExistingBusinessStructure()) && !JdbcTargets.legacyExistingStructure(settings.product, settings.productId())
                || routing.shards(table) != null))
            throw new IllegalStateException("TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED");
        if(sqlTarget!=null)sqlTarget.projectionPreview(table,settings.acknowledgeTextConversions);
        var pairing = JdbcTargetPairings.find(table.sourceEngine, settings.productId());
        if (pairing != null) pairing.validateProjection(table);
        validateNativeTable(sqlTarget,table,settings.product,settings.uniquePolicy);
        if(settings.product.mppCatalog() && settings.uniquePolicy != UniquePolicy.DOWNGRADE_BUSINESS)
            throw new IllegalArgumentException("MPP_TARGET_UNIQUE_POLICY_UNSUPPORTED");
        var plan = reuse && settings.nativePlan == null ? null : conversion(table);
        var physical = settings.nativePlan == null ? null : settings.nativePlan.physicalTable(settings.verifiedOutput,plan);
        String definition=reuse?null:columnDefinitions(table,plan,physical);
        List<IndexPolicy.Decision> indexes=reuse?List.of():indexPlan(table);
        // A replayed partial index is verified against both the registered schema hash and
        // the native catalog. Never pass it to ordinary index creation, even on restart.
        var partial=new ArrayList<JdbcTargetSchemaChanges.ZeroFilteredIndex>();
        for(var it=indexes.iterator();it.hasNext();) {
            var decision=it.next();
            if (!"REQUIRES_PLAN".equals(decision.action)) continue;
            var reviewed=IndexPolicy.reviewedPartial(table,decision);
            if (reviewed==null) throw new IllegalStateException("INDEX_CONVERSION_REQUIRES_PLAN");
            partial.add(reviewed);
            it.remove();
        }
        if(sqlTarget!=null)sqlTarget.validatePreparedTable(table,targetName(table),keys(table),plannedIndexes(indexes));
        try(Connection c=connect()){
            if (sessionWriter != null) sessionWriter.verifySourcePair(c, table.sourceEngine);
            if (pairing != null) pairing.checkConnection(c);
            inTransaction(c,()->{
                locked(c,epoch);
                boolean known=registered(c,table);
                for (var index:partial) {
                    if (!known) throw new IllegalStateException("INDEX_CONVERSION_REQUIRES_PLAN");
                    nativeSchemaChanges().verifyZeroFilteredIndex(c,maintenanceRelation(table),index,true,
                            "TARGET_INDEX_DEFINITION_MISMATCH");
                }
                if(reuse){
                    if(!exists(c,table))throw new IllegalStateException(known?"TARGET_TABLE_MISSING_REBUILD_REQUIRED":"TARGET_EXISTING_STRUCTURE_REQUIRED");
                    validateShape(c,table,null,settings.existingForeignKeys);
                }else createNamespace(c,destination(table));
                initializeOwnership(c,destination(table),sessionWriter!=null);
                locked(c,epoch);
                TargetOwnership.claim(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                boolean existing=exists(c,table);
                if (settings.requireNewTables && !known && existing)
                    throw new IllegalStateException("ROUTE_TARGET_ALREADY_EXISTS");
                if(known&&!existing)throw new IllegalStateException("TARGET_TABLE_MISSING_REBUILD_REQUIRED");
                if(reuse&&!existing)throw new IllegalStateException("TARGET_EXISTING_STRUCTURE_REQUIRED");
                var layout=routing.shards(table);
                if(layout!=null){
                    var shards=new JdbcHashShards(settings);
                    if(known){
                        shards.verify(c,table.id,route(table),layout);
                        for(var leaf:layout.partitions())
                            TargetOwnership.verify(c,leaf.namespace(),leaf.table(),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                    }else{
                        if(existing)throw new IllegalStateException("HASH_SHARD_TARGET_ALREADY_EXISTS");
                        for(String schema:layout.partitions().stream().map(TableRouting.Destination::namespace).distinct().toList()){
                            if(schema.equals(destination(table)))continue;
                            createNamespace(c,schema);
                            initializeOwnership(c,schema,false);
                        }
                        shards.create(c,route(table),layout,definition);
                        for(var leaf:layout.partitions())
                            TargetOwnership.claim(c,leaf.namespace(),leaf.table(),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                        shards.register(c,table.id,route(table),layout);
                    }
                }else if(!existing){
                    createNamespace(c,destination(table));
                    if (bootstrap != null) {
                        bootstrap.createTable(c, maintenanceRelation(table), definition);
                    } else {
                        String collation = physical != null ? physical.tableCollation()
                                : pairing == null ? null : pairing.tableCollation();
                        String storage = tableStorage(collation);
                        ddl(c,"CREATE TABLE IF NOT EXISTS "+table(table)+" ("+definition+")"+storage);
                    }
                }
                // Native DDL can commit; reacquire the local fence before registering any result.
                locked(c,epoch);validateShape(c,table,null,settings.existingForeignKeys);
                if(settings.existingForeignKeys)verifyOwnedForeignKeys(c,table);
                TargetOwnership.verify(c,destination(table),targetName(table),settings.pipelineId,settings.id,settings.generation,ownershipTable());
                if(!known){
                    try(Statement st=c.createStatement();ResultSet rs=st.executeQuery(probeAnyRow(table))){if(rs.next())throw new IllegalStateException("EXISTING_TARGET_REQUIRES_PLAN");}
                }
                if(!reuse && (!existing || physical == null))createIndexes(c,table,indexes);
                if (physical != null) physical.verify(c,destination(table),targetName(table),table);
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
        if(sqlTarget!=null)return sqlTarget.firstRowQuery(table(table));
        return "SELECT 1 FROM "+table(table)+" LIMIT 1";
    }
    private List<IndexPolicy.Decision> indexPlan(TableSchema table) {
        return IndexPolicy.plan(table,settings.product,settings.uniquePolicy,settings.nativePlan != null);
    }

    void createIndexes(Connection c,TableSchema table,List<IndexPolicy.Decision> indexes)throws Exception{
        Map<String,List<String>> columns=new HashMap<>();Map<String,Boolean> unique=new HashMap<>();
        Set<String> nonPlainIndexes=new HashSet<>();
        var nativeIndexes=sqlTarget==null?null:sqlTarget.indexes(c,destination(table),targetName(table));
        if(legacyBusinessCatalog!=null)nativeIndexes=legacyBusinessCatalog.indexes(c,destination(table),targetName(table));
        if(nativeIndexes!=null){
            nativeIndexes.forEach((name,index)->{
                columns.put(name,index.columns());
                unique.put(name,index.unique());
                if(!index.ascending())nonPlainIndexes.add(name);
            });

        }else try(ResultSet rs=c.getMetaData().getIndexInfo(catalogNamespace()?destination(table):c.getCatalog(),catalogNamespace()?null:destination(table),targetName(table),false,false)){
            while(rs.next()){String name=rs.getString("INDEX_NAME"),column=rs.getString("COLUMN_NAME");if(name==null||column==null)continue;columns.computeIfAbsent(name,k->new ArrayList<>()).add(column);unique.put(name,!rs.getBoolean("NON_UNIQUE"));}
        }
        for(IndexPolicy.Decision index:indexes){
            if(columns.containsKey(index.targetName)){
                if(nonPlainIndexes.contains(index.targetName)
                        ||!columns.get(index.targetName).equals(index.columns)||unique.get(index.targetName)!=index.unique)
                    throw new IllegalStateException("TARGET_INDEX_DEFINITION_MISMATCH");
            }else if (bootstrap != null) {
                bootstrap.createIndex(c, maintenanceRelation(table), index.targetName, index.columns, index.unique);
            }else ddl(c,"CREATE "+(index.unique?"UNIQUE ":"")+"INDEX "+(sqlTarget!=null&&sqlTarget.qualifyIndexName()?q(destination(table))+".":"")+q(index.targetName)+" ON "+table(table)+" ("+index.columns.stream().map(this::q).collect(Collectors.joining(","))+")");
        }
        // Existing unique constraints cannot be silently dropped. Produce a separate migration plan.
        if(settings.uniquePolicy==UniquePolicy.DOWNGRADE_BUSINESS)for(String name:columns.keySet())if(unique.get(name)&&!columns.get(name).equals(keys(table))&&!columns.get(name).equals(table.identityKey)){
            String restored=supportsNativeMaintenance()
                    ?AdoptedUnique.runtimeConstraint(c,settings,destination(table),table):null;
            if(!name.equals(restored))throw new IllegalStateException("EXISTING_UNIQUE_REQUIRES_PLAN");
        }
    }
    private void bind(PreparedStatement p,int n,TableSchema table,TableSchema.Column col,Cell value)throws Exception{
        if(value==null||!value.present)throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");
        if(value.value==null){p.setNull(n,sqlTarget==null?Types.NULL:sqlTarget.nullJdbcType(col));return;}
        String v=value.value;
        if(sqlTarget!=null)sqlTarget.validateValue(col,v);
        if(sqlTarget!=null&&sqlTarget.bindsCharacterStream(col)){
            p.setCharacterStream(n,new java.io.StringReader(col.type==TableSchema.Type.JSON?JsonValues.text(v):v));
            return;
        }
        if(sqlTarget!=null&&sqlTarget.bindsNationalText(col)){
            p.setNString(n,col.type==TableSchema.Type.JSON?JsonValues.text(v):v);return;
        }
        if(dialect!=null&&dialect.bindNative(p,n,col,v))return;
        if(sqlTarget!=null&&sqlTarget.bindNative(p,n,col,v))return;
        if(sqlTarget!=null&&sqlTarget.bindAsText(col.type)){
            p.setString(n,col.type==TableSchema.Type.JSON?JsonValues.text(v):v);
            return;
        }
        var mapping = legacyColumn(settings.productId(), col);
        if(mapping!=null){p.setObject(n,v,mapping.bindingType());return;}
        switch(col.type){
            case INT64:p.setLong(n,new BigDecimal(v).longValueExact());break;
            case UINT64:case DECIMAL:p.setBigDecimal(n,new BigDecimal(v));break;
            case FLOAT32:p.setFloat(n,Float.parseFloat(v));break;
            case FLOAT64:p.setDouble(n,Double.parseDouble(v));break;
            case BOOLEAN:if(!Arrays.asList("true","false","1","0").contains(v))throw new IllegalArgumentException("BOOLEAN_VALUE_INVALID");p.setBoolean(n,v.equals("true")||v.equals("1"));break;
            case BYTES:case GEOMETRY:
                byte[] bytes = Base64.getDecoder().decode(v);
                if (settings.nativeTypeProfile != null) {
                    var pairing = TargetConversion.nativePairing(settings.nativeTypeProfile, settings.sourceProduct,
                            settings.productId(), table);
                    if (pairing != null) bytes = pairing.binaryParameter(settings.nativeTypeProfile, table, col, bytes);
                }
                p.setBytes(n,bytes);
                break;
            case DATE:
                TemporalValues.bindDate(p,n,col,v);
                break;
            case DATETIME:case TIMESTAMP:
                if(TemporalValues.isMicrosecondTimestamp(col))p.setObject(n,TemporalValues.microsecondTimestamp(v));
                else if((JdbcVendorProfiles.readsCivilDateLocally(settings.productId())
                              || legacyWriter != null && legacyWriter.existingTables() != null
                              && legacyWriter.existingTables().readsCivilDateLocally(settings.productId()))
                        &&CivilDateTime.isLegacySecondPrecision(col))p.setObject(n,CivilDateTime.localTime(v));
                else p.setTimestamp(n,Timestamp.valueOf(v));
                break;
            case JSON:case TIME:
                String encoded=col.type==TableSchema.Type.JSON?JsonValues.text(v):v;
                if(legacyWriter!=null&&legacyWriter.bind(p,n,col,encoded))break;
                var storage = EmbeddedStorage.target(settings.productId());
                if (storage != null) storage.bindTargetText(p, n, encoded);
                else p.setObject(n,encoded,Types.OTHER);
                break;
            default:p.setString(n,v);
        }
    }
    private void image(TableSchema table,List<Cell> row){if(row==null||row.size()!=table.columns.size())throw new IllegalArgumentException("ROW_WIDTH_INVALID");for(Cell cell:row)if(cell==null||!cell.present)throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");}
    private PreparedStatement prepareInsert(Connection connection,TableSchema table)throws SQLException{
        List<String> columns=new ArrayList<>(table.columns.stream().map(col->q(col.name)).toList());
        if(table.keyless())columns.add(q(ROW_ID));
        return connection.prepareStatement("INSERT INTO "+table(table)+" ("+String.join(",",columns)
                +") VALUES ("+String.join(",",Collections.nCopies(columns.size(),"?"))+")");
    }

    private void bindInsert(PreparedStatement statement,TableSchema table,List<Cell> row,String rowId)throws Exception{
        image(table,row);
        for(int index=0;index<row.size();index++)bind(statement,index+1,table,table.columns.get(index),row.get(index));
        if(table.keyless()){
            requireRowId(rowId);
            statement.setString(row.size()+1,rowId);
        }
    }

    private void insert(Connection c,TableSchema table,List<Cell> row,String rowId)throws Exception{
        try(PreparedStatement statement=prepareInsert(c,table)){
            bindInsert(statement,table,row,rowId);
            if(statement.executeUpdate()!=1)throw new IllegalStateException("TARGET_INSERT_COUNT_MISMATCH");
        }
    }

    private void writeSnapshotRows(Connection connection,TableSchema table,String snapshotId,Journal.SnapshotPart part)
            throws Exception {
        Savepoint beforeRows=null;
        try{
            var metadata=connection.getMetaData();
            if(part.rows.size()>1&&metadata.supportsBatchUpdates()&&metadata.supportsSavepoints()){
                beforeRows=connection.setSavepoint();
                try(PreparedStatement statement=prepareInsert(connection,table)){
                    if(writeSnapshotRows(statement,table,snapshotId,part,true))return;
                }
            }
        }catch(SQLFeatureNotSupportedException unsupported){
            // Some drivers advertise batched writes but disable them for this statement.
        }
        if(beforeRows!=null)connection.rollback(beforeRows);
        try(PreparedStatement statement=prepareInsert(connection,table)){
            writeSnapshotRows(statement,table,snapshotId,part,false);
        }
    }

    private boolean writeSnapshotRows(PreparedStatement statement,TableSchema table,String snapshotId,
                                      Journal.SnapshotPart part,boolean batch)throws Exception {
        var bucket=routing.bucket(table);
        int queued=0;
        for(int ordinal=0;ordinal<part.rows.size();ordinal++){
            List<Cell> row=part.rows.get(ordinal);
            if(bucket!=null&&!bucket.includes(table,row))continue;
            String rowId=table.keyless()?Codec.sha256(snapshotId+":"+part.part+":"+ordinal):null;
            bindInsert(statement,table,row,rowId);
            if(batch){
                statement.addBatch();
                if(++queued==256){
                    if(!verifyBatch(statement,queued))return false;
                    queued=0;
                }
            }else if(statement.executeUpdate()!=1)throw new IllegalStateException("TARGET_INSERT_COUNT_MISMATCH");
        }
        return queued==0||verifyBatch(statement,queued);
    }

    private static boolean verifyBatch(PreparedStatement statement,int expected)throws SQLException{
        int[] counts=statement.executeBatch();
        statement.clearBatch();
        if(counts.length!=expected)throw new IllegalStateException("TARGET_INSERT_COUNT_MISMATCH");
        boolean exact=true;
        for(int count:counts){
            if(count==Statement.SUCCESS_NO_INFO)exact=false;
            else if(count!=1)throw new IllegalStateException("TARGET_INSERT_COUNT_MISMATCH");
        }
        return exact;
    }
    private void requireRowId(String id){if(id==null||!id.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("ROW_IDENTITY_REQUIRED");}
    private void repairProduct(){
        if(settings.tableRoutes.stream().anyMatch(rule->rule.shardBucket()!=null))
            throw new IllegalArgumentException("SHARD_BUCKET_REPAIR_REQUIRES_PLAN");
        if(!supportsRecoveryReceipts())throw new IllegalArgumentException("REPAIR_TARGET_PROFILE_UNVERIFIED");}
    private boolean repairStorageExists(Connection c)throws SQLException{
        try(ResultSet tables=c.getMetaData().getTables(catalogNamespace()?settings.metadataSchema:c.getCatalog(),
                catalogNamespace()?null:settings.metadataSchema,metadataName("repair"),new String[]{"TABLE"})){
            while(tables.next())if(metadataName("repair").equals(tables.getString("TABLE_NAME")))return true;
            return false;
        }
    }
    /** Explicit preparation creates only receipts, never missing job/table/ownership metadata. */
    public void prepareRepair()throws Exception{
        repairProduct();try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){
            c.setAutoCommit(false);locked(c,null);
            ddl(c,"CREATE TABLE IF NOT EXISTS "+metadata("repair")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,plan_id VARCHAR(36) NOT NULL,table_id VARCHAR(64) NOT NULL,plan_hash VARCHAR(64) NOT NULL,before_root VARCHAR(64) NOT NULL,after_root VARCHAR(64) NOT NULL,schema_hash VARCHAR(64) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),transaction_hash VARCHAR(64),deleted_rows BIGINT NOT NULL,inserted_rows BIGINT NOT NULL,actor VARCHAR(128) NOT NULL,request_hash VARCHAR(64) NOT NULL,committed_at VARCHAR(40) NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,plan_id,table_id))"+tableStorage(null));
            locked(c,null);validateRepairStorage(c);guard.verify();c.commit();
        }
    }
    private void validateRepairStorage(Connection c)throws SQLException{
        try(Statement sql=c.createStatement();ResultSet rows=sql.executeQuery("SELECT pipeline_id,subscription_id,plan_id,table_id,plan_hash,before_root,after_root,schema_hash,epoch,stream_seq,transaction_id,transaction_hash,deleted_rows,inserted_rows,actor,request_hash,committed_at FROM "+metadata("repair")+" WHERE 1=0")){
            ResultSetMetaData m=rows.getMetaData();if(m.getColumnCount()!=17)throw new IllegalStateException("REPAIR_RECEIPT_SHAPE_INVALID");
            int[] lengths={128,128,36,64,64,64,64,64,0,0,512,64,0,0,128,64,40};for(int i=0;i<lengths.length;i++)if(lengths[i]==0?m.getColumnType(i+1)!=Types.BIGINT:m.getColumnType(i+1)!=Types.VARCHAR||m.getPrecision(i+1)<lengths[i])throw new IllegalStateException("REPAIR_RECEIPT_SHAPE_INVALID");
        }
        Map<Short,String> primary=new TreeMap<>();try(ResultSet keys=c.getMetaData().getPrimaryKeys(catalogNamespace()?settings.metadataSchema:c.getCatalog(),catalogNamespace()?null:settings.metadataSchema,metadataName("repair"))){while(keys.next())primary.put(keys.getShort("KEY_SEQ"),keys.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));}if(!new ArrayList<>(primary.values()).equals(Arrays.asList("pipeline_id","subscription_id","plan_id","table_id")))throw new IllegalStateException("REPAIR_RECEIPT_PRIMARY_KEY_INVALID");
        if(legacyWriter!=null)legacyWriter.requireTransactionalReceipts(c,settings.metadataSchema,
                List.of(metadataName("job"),metadataName("table"),metadataName("repair")),"REPAIR_RECEIPT_ENGINE_INVALID");
    }
    public void checkRepairDependencies(TableSchema table,Checkpoint expected)throws Exception{
        repairProduct();try(Connection c=connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){c.setAutoCommit(false);Checkpoint actual=locked(c,expected.epoch);if(!Codec.encode(actual).equals(Codec.encode(expected)))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");if(!"COMPLETE".equals(snapshotCheckpoint(c,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),targetName(table));validateShape(c,table);c.rollback();}
    }

    public record UniqueCheck(String tableId, String schema, String table, String sourceIndex, List<String> columns,
                              String state, Long duplicateGroups, Long conflictingRows) {}

    public record UniqueRestoreObservation(String schema, String table, List<String> columns, String ordinaryIndex,
                                           String proposedConstraint, String physicalHash, long rows, String root) {}

    public UniqueRestoreObservation planUniqueRestoration(Checkpoint expected, TableSchema model, String sourceIndex,
                                                          PausedRepairFence fence, RepairProbe probe,
                                                          int rowBytes, long maximumMillis) throws Exception {
        if (!supportsNativeMaintenance() || expected == null) {
            throw new IllegalArgumentException("UNIQUE_RESTORE_TARGET_PROFILE_UNSUPPORTED");
        }
        IndexPolicy.Decision index = uniqueRestorationIndex(model, sourceIndex);
        try (Connection c = connect(); RepairConnectionGuard guard = new RepairConnectionGuard(c, maximumMillis)) {
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            try (JdbcTargetRead reader = new JdbcTargetRead(c, model, settings.product, settings.productId(), dialect, validationSql(model),
                    rowBytes, maximumMillis, connection -> {
                        uniqueRestoreSession(connection, maximumMillis);
                        lockMaintenanceTable(connection, model, RelationLock.SHARE);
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

    static void verifyReceiptLayoutBusinessShape(Connection connection, Settings settings, TableSchema table) throws Exception {
        try (var detached = new JdbcSink(settings, OpenMode.DETACHED)) { detached.validateShape(connection, table); }
    }

    static JdbcSink openSchemaReview(Settings settings,Connection c)throws Exception{
        var dialect = JdbcTargets.dialect(settings.product, settings.jdbcPolicy);
        if(dialect==null || !dialect.matchesSharedDdlServer(c))
            throw new IllegalStateException(DatabaseSources.defaultV1Error("schemaReview", "JDBC_SCHEMA_RECOVERY_UNSUPPORTED"));
        JdbcSink sink=new JdbcSink(settings,OpenMode.DETACHED);
        sink.skipAware=sink.skipColumns(c,false)==2;
        return sink;
    }

    JdbcSchemaRecovery.TargetCut reviewSchemaCut(Connection c,TableSchema before,TableSchema after,
                                io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange index,Journal.SnapshotState original,
                                long sequence,boolean applying,boolean split,boolean completed)throws Exception{
        TableSchema table=completed?after:before;
        if(routing.shards(table)!=null||routing.bucket(table)!=null)
            throw new IllegalStateException("HASH_SHARD_SCHEMA_MIGRATION_REQUIRES_PLAN");
        var policy = nativeSchemaChanges().reviewPolicy();
        if(!supportsNativeMaintenance()||!includes(table)||table.primaryKey.isEmpty())
            throw new IllegalStateException(policy.invalidScope());
        Checkpoint target=locked(c,null);
        if(target.sequence!=sequence||target.skipOperation!=null)
            throw new IllegalStateException(policy.changedCut());
        lockMaintenanceTable(c,table,applying ? RelationLock.ACCESS_EXCLUSIVE : RelationLock.ACCESS_SHARE);
        SnapshotCheckpoint snapshot=snapshotCheckpoint(c,table);
        if(!"COMPLETE".equals(snapshot.state)||!original.snapshotId.equals(snapshot.snapshotId)
                ||original.rows!=snapshot.rows||original.nextPart!=snapshot.nextPart)
            throw new IllegalStateException(policy.incompleteSnapshot());
        validateShape(c,table);
        if(applying)RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),targetName(table));
        IndexPolicy.Decision projection=null,renamed=null;
        String indexIdentity=null;
        if(index!=null){
            if(index.renameTo()!=null){
                projection=reviewedIndexProjection(before,index.name());
                renamed=reviewedIndexProjection(after,index.renameTo());
                if(projection.targetName.equals(renamed.targetName)||projection.unique!=renamed.unique
                        ||!projection.columns.equals(renamed.columns)||!projection.action.equals(renamed.action))
                    throw new IllegalStateException(policy.indexPlanRequired());
                indexIdentity=verifyReviewedIndex(c,table,completed?renamed:projection,true);
                verifyReviewedIndex(c,table,completed?projection:renamed,false);
            }else{
                projection=reviewedIndexProjection(index.drop()?before:after,index.name());
                verifyReviewedIndex(c,table,projection,completed!=index.drop());
            }
        }else if(completed)verifyReviewedColumn(c,table);
        var relation = nativeSchemaChanges().relationWitness(c, maintenanceRelation(table),
                split ? WitnessScope.SPLIT_STORAGE : WitnessScope.STORAGE, policy.relationRequired());
        var cut = new ArrayList<>(Arrays.asList(relation.object(), relation.storage(), target.transactionId, target.transactionHash));
        if (split) {
            cut.add(relation.server());
            cut.add(relation.database());
        }
        if (indexIdentity != null) cut.add(indexIdentity);
        return new JdbcSchemaRecovery.TargetCut(table(table), Codec.sha256(Codec.encode(cut)), projection, renamed);
    }

    boolean segmentedRoute(TableSchema table) {
        return routing.shards(table) != null || routing.bucket(table) != null;
    }

    boolean explicitRoute(TableSchema table) {
        return settings.tableRoutes.stream().anyMatch(rule -> rule.sourceDatabase().equals(table.database)
                && rule.sourceTable().equals(table.name));
    }

    void verifySchemaDependencies(Connection connection, TableSchema table) throws Exception {
        RepairDependencies.verify(connection, settings.product, settings.jdbcPolicy, destination(table), targetName(table));
    }

    void verifySchemaOwnership(Connection connection, TableSchema table, boolean lock) throws SQLException {
        if (lock) TargetOwnership.lockAndVerify(connection, destination(table), targetName(table), settings.pipelineId,
                settings.id, settings.generation, ownershipTable());
        else TargetOwnership.verify(connection, destination(table), targetName(table), settings.pipelineId,
                settings.id, settings.generation, ownershipTable());
    }

    void renameSchemaOwnership(Connection connection, TableSchema before, TableSchema after) throws SQLException {
        TargetOwnership.rename(connection, destination(before), targetName(before), targetName(after), settings.pipelineId,
                settings.id, settings.generation, ownershipTable());
    }

    List<IndexPolicy.Decision> schemaIndexes(TableSchema table) {
        return indexPlan(table);
    }

    boolean schemaChangeApplied(Connection c,TableSchema before,TableSchema after)throws SQLException{
        var policy = nativeSchemaChanges().reviewPolicy();
        try(PreparedStatement query=c.prepareStatement("SELECT schema_version,schema_hash FROM "+metadata("table")
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id=?"+forUpdate())){
            query.setString(1,settings.pipelineId);
            query.setString(2,settings.id);
            query.setString(3,before.id);
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException(policy.changedCut());
                int version=rows.getInt(1);
                TableSchema expected=version==after.version?after:before;
                if(version!=expected.version||!Codec.sha256(Codec.encode(expected)).equals(rows.getString(2)))
                    throw new IllegalStateException(policy.changedCut());
                return version==after.version;
            }
        }
    }

    IndexPolicy.Decision reviewedIndexProjection(TableSchema table,String name){
        var policy = nativeSchemaChanges().reviewPolicy();
        var projection=indexPlan(table).stream()
                .filter(decision->name.equals(decision.sourceName)).findFirst()
                .orElseThrow(()->new IllegalStateException(policy.indexPlanRequired()));
        if(!policy.indexActions().contains(projection.action))
            throw new IllegalStateException(policy.indexPlanRequired());
        return projection;
    }

    String verifyReviewedIndex(Connection c,TableSchema table,IndexPolicy.Decision index,boolean present)throws SQLException{
        var changes = nativeSchemaChanges();
        var policy = changes.reviewPolicy();
        return changes.verifyOrdinaryIndex(c, maintenanceRelation(table), index.targetName,
                index.columns, index.unique, present, policy.indexNameConflict(), policy.changedCut());
    }

    private void verifyReviewedColumn(Connection c,TableSchema table)throws SQLException{
        var column=table.columns.getLast();
        var changes = nativeSchemaChanges();
        changes.verifyNullableColumn(c, maintenanceRelation(table), column.name, type(table, column), changes.reviewPolicy().changedCut());
    }

    void applyReviewedSchema(Connection c,TableSchema before,TableSchema after,
                               io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange change,JdbcSchemaRecovery.TargetCut destination)throws Exception{
        IndexPolicy.Decision index=destination.index(),renamed=destination.renamedIndex();
        var relation = maintenanceRelation(before);
        var changes = nativeSchemaChanges();
        String stale = changes.reviewPolicy().changedCut();
        if(index==null){
            TableSchema.Column added=after.columns.getLast();
            changes.addColumn(c, relation, new JdbcTargetSchemaChanges.AddedColumn(added.name, type(after, added), null, null, null, false));
        }else if(renamed!=null){
            String identity=verifyReviewedIndex(c,before,index,true);
            changes.alter(c, relation, Alteration.INDEX_RENAME, index.targetName, renamed.targetName);
            if(!identity.equals(verifyReviewedIndex(c,after,renamed,true)))
                throw new IllegalStateException(stale);
        }else if(change.drop()){
            changes.alter(c, relation, Alteration.INDEX_DROP, index.targetName, null);
        }else createIndexes(c,after,List.of(index));
        if(change!=null)verifyReviewedIndex(c,after,index,renamed==null&&!change.drop());
        validateShape(c,after);
        updateMigratedSchema(c,before,after,stale);
    }

    void updateMigratedSchema(Connection c, TableSchema before, TableSchema after, String conflict) throws SQLException {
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

    /** Cut, target checkpoint, table DDL and native operation receipt share one target transaction. */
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
            lockMaintenanceTable(c, model, RelationLock.ACCESS_EXCLUSIVE);
            verifyUniqueRestoreTarget(c, expected, model, true);
            var nativeTarget = nativeMaintenance();
            nativeTarget.requireSafeDdlSession(c, "UNIQUE_RESTORE");
            try (JdbcTargetRead reader = new JdbcTargetRead(c, model, settings.product, settings.productId(), dialect, validationSql(model),
                    rowBytes, maximumMillis, connection -> guard.verify())) {
                UniqueRestoreObservation observed = observeUniqueRestore(c, model, index, scanRepair(reader, probe));
                checkApproval.verify(observed);
                nativeTarget.installUniqueConstraint(c, observed.schema, observed.table, observed.proposedConstraint, observed.columns);
                String nativeHash = nativeTarget.restoredConstraint(c, observed.schema, observed.table,
                        observed.proposedConstraint, observed.columns);
                UniqueRestoreOperation.Receipt receipt = new UniqueRestoreOperation.Receipt(approval, observed.schema,
                        observed.table, observed.columns, observed.proposedConstraint, nativeHash, java.time.Instant.now().toString());
                nativeTarget.uniqueRestorationReceipts(settings.metadataSchema).insert(c, receipt);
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
        if (!supportsNativeMaintenance() || !settings.pipelineId.equals(approval.pipelineId())
                || !settings.id.equals(approval.targetId()) || !settings.generation.equals(approval.generation())
                || !settings.fingerprint.equals(approval.fingerprint()) || !model.id.equals(approval.tableId())
                || !includes(model)) throw new IllegalStateException("UNIQUE_RESTORE_SCOPE_INVALID");
    }

    private UniqueRestoreOperation.Receipt priorUniqueRestore(Connection c, TableSchema model,
                                                              UniqueRestoreOperation.Approval approval) throws Exception {
        UniqueRestoreOperation.Receipt receipt = nativeMaintenance()
                .uniqueRestorationReceipts(settings.metadataSchema).find(c, approval);
        if (receipt == null) return null;
        IndexPolicy.Decision index = uniqueRestorationIndex(model, approval.sourceIndex());
        lockMaintenanceTable(c, model, RelationLock.ACCESS_SHARE);
        if (!destination(model).equals(receipt.schema()) || !targetName(model).equals(receipt.table())
                || !constraintName(index).equals(receipt.constraint()) || !index.columns.equals(receipt.columns())
                || !"COMPLETE".equals(snapshotCheckpoint(c, model).state)
                || !receipt.nativeSha256().equals(nativeMaintenance().restoredConstraint(c,
                        receipt.schema(), receipt.table(), receipt.constraint(), receipt.columns()))) {
            throw new IllegalStateException("UNIQUE_RESTORE_NATIVE_CONSTRAINT_CHANGED");
        }
        return receipt;
    }

    private void uniqueRestoreSession(Connection c, long maximumMillis) throws SQLException {
        dialect.prepareUniqueReview(c, maximumMillis, true);
    }

    JdbcTargetMaintenance.Relation maintenanceRelation(TableSchema table) {
        return new JdbcTargetMaintenance.Relation(destination(table), targetName(table));
    }

    void lockMaintenanceTable(Connection c, TableSchema model, RelationLock mode) throws SQLException {
        nativeMaintenance().lockRelation(c, maintenanceRelation(model), mode);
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
        String physicalHash = nativeMaintenance().observeOrdinaryIndex(c, schema, model, targetName(model),
                index.targetName, index.columns, constraint, false);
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

    /** The caller holds the cut's journal fence. The target transaction only reads and takes locks. */
    public List<UniqueCheck> reviewUniqueConstraints(Checkpoint expected, List<TableSchema> tables,
                                                   PausedRepairFence fence, long maximumMillis) throws Exception {
        if (!supportsNativeMaintenance() || dialect == null || expected == null || maximumMillis < 1000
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
            dialect.prepareUniqueReview(c, maximumMillis, false);
            // Pin physical relations before the first MVCC query, including non-MVCC-safe table truncation.
            for (TableSchema model : plans.keySet()) {
                guard.verify();
                lockMaintenanceTable(c, model, RelationLock.ACCESS_SHARE);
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
        return indexPlan(table).stream()
                .filter(index -> uniqueNames.contains(index.sourceName) && !"CREATE".equals(index.action)).toList();
    }

    private void verifyUniqueReviewTable(Connection c, TableSchema model) throws Exception {
        dialect.verifyUniqueReviewRelation(c, destination(model), targetName(model));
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
            reader=new JdbcTargetRead(c,table,settings.product,settings.productId(),dialect,validationSql(table),plan.maximumRowBytes,plan.maximumMillis,connection->{
                Checkpoint current=locked(connection,expected.epoch);if(!Codec.encode(current).equals(Codec.encode(expected)))throw new IllegalStateException("VALIDATION_TARGET_CHECKPOINT_MISMATCH");
                if(!"COMPLETE".equals(snapshotCheckpoint(connection,table).state))throw new IllegalStateException("SINK_SNAPSHOT_INCOMPLETE");RepairDependencies.verify(connection,settings.product,settings.jdbcPolicy,destination(table),targetName(table));validateShape(connection,table);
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
    private void verifyOwnedForeignKeys(Connection c,TableSchema table)throws SQLException{
        var nativeTarget = nativeMaintenance();
        Set<String> namespaces = routing.namespaces();
        for (var key : nativeTarget.foreignKeys(c, maintenanceRelation(table))) {
            if (!JdbcTargets.referentialAction(settings.productId(), key.updateAction()).allowsIndependentChanges()
                    || !JdbcTargets.referentialAction(settings.productId(), key.deleteAction()).allowsIndependentChanges()
                    || !namespaces.contains(key.child().schema()) || !namespaces.contains(key.parent().schema()))
                throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");
            try {
                TargetOwnership.verify(c, key.child().schema(), key.child().name(), settings.pipelineId, settings.id,
                        settings.generation, ownershipTable());
                TargetOwnership.verify(c, key.parent().schema(), key.parent().name(), settings.pipelineId, settings.id,
                        settings.generation, ownershipTable());
            } catch (IllegalStateException external) {
                throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED", external);
            }
        }
    }

    Map<String,String> reviewTruncate(Connection c,Map<TableSchema,String> snapshots,long sequence,
                                               boolean sourceRestartsIdentity)throws Exception{
        var profile = nativeMaintenance().truncateProfile();
        Checkpoint cut=locked(c,null);
        if(cut.sequence!=sequence||cut.skipOperation!=null)throw profile.failure("_TARGET_CUT_CHANGED");
        return truncateCuts(c,snapshots,cut,RelationLock.SHARE_ROW_EXCLUSIVE,sourceRestartsIdentity,profile);
    }

    private Map<String,String> truncateCuts(Connection c,Map<TableSchema,String> snapshots,Checkpoint cut,
                                                    RelationLock lockMode,boolean sourceRestartsIdentity,
                                                    JdbcTargetMaintenance.TruncateProfile profile)throws Exception{
        var ordered=snapshots.keySet().stream().sorted(Comparator.comparing(this::table)).toList();
        for(var table:ordered)lockMaintenanceTable(c,table,lockMode);
        var oids=new TreeMap<String,String>();
        for(var table:ordered){
            if(!includes(table)||table.primaryKey.isEmpty())throw profile.failure("_TARGET_UNSUPPORTED");
            var snapshot=snapshotCheckpoint(c,table);
            if(!"COMPLETE".equals(snapshot.state)||!Objects.equals(snapshots.get(table),snapshot.snapshotId))
                throw profile.failure("_TARGET_CUT_CHANGED");
            validateShape(c,table,null,settings.existingForeignKeys);
            if(settings.existingForeignKeys)verifyOwnedForeignKeys(c,table);
            oids.put(table.id,nativeMaintenance().verifyPlainRelation(c,maintenanceRelation(table)));
        }
        var allowed = new HashSet<>(oids.values());
        var cuts = new TreeMap<String,String>();
        var nativeTarget = nativeMaintenance();
        for (var table : ordered) {
            cuts.put(table.id, nativeTarget.truncateProof(c, oids.get(table.id), allowed, snapshots.get(table),
                    cut.sequence, cut.transactionId, cut.transactionHash, sourceRestartsIdentity));
        }
        return cuts;
    }

    private void applyApprovedTruncate(Connection c,Checkpoint cut,List<Change> frame,
                                       JdbcTargetMaintenance.TruncateProfile profile)throws Exception{
        var snapshots=new LinkedHashMap<TableSchema,String>();
        String sourceIdentity=frame.getFirst().attributes.get(profile.restartIdentityKey());
        if(sourceIdentity!=null&&!"true".equals(sourceIdentity))
            throw profile.failure("_APPROVAL_INVALID");
        for(var marker:frame){
            if(!Objects.equals(sourceIdentity,marker.attributes.get(profile.restartIdentityKey())))
                throw profile.failure("_APPROVAL_INVALID");
            String expected = marker.attributes.get("target." + settings.id);
            if (expected == null || !expected.matches("[0-9a-f]{64}"))
                throw profile.failure("_TARGET_UNSUPPORTED");
            TableSchema table=preparedTable(marker);
            if(snapshots.containsKey(table))throw profile.failure("_TARGET_CUT_CHANGED");
            snapshots.put(table,marker.attributes.get("snapshotId"));
        }
        var nativeTarget = nativeMaintenance();
        nativeTarget.beginTruncateSession(c);
        var cuts=truncateCuts(c,snapshots,cut,RelationLock.ACCESS_EXCLUSIVE,"true".equals(sourceIdentity),profile);
        for(var marker:frame){
            if(!cuts.get(marker.tableId).equals(marker.attributes.get("target."+settings.id)))
                throw profile.failure("_TARGET_CUT_CHANGED");
        }
        nativeTarget.requireSafeDdlSession(c, profile.errorPrefix());
        nativeTarget.truncate(c, snapshots.keySet().stream().map(this::maintenanceRelation).toList());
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
        if (dialect != null && dialect.allowsKeyOnlyBeforeImage(table)) {
            if (change.before == null || change.before.size() != table.columns.size())
                throw new IllegalArgumentException("ROW_WIDTH_INVALID");
            for (String key : table.primaryKey)
                if (!change.before.get(table.column(key)).present) throw new IllegalArgumentException("ROW_IMAGE_INCOMPLETE");
        } else image(table, change.before);
        boolean update=operation==Change.Operation.UPDATE;if(update)image(table,change.after);
        String where=keys(table).stream().map(k->q(k)+"=?").collect(Collectors.joining(" AND "));
        String query=update?"UPDATE "+table(table)+" SET "+table.columns.stream().map(col->q(col.name)+"=?").collect(Collectors.joining(","))+" WHERE "+where:"DELETE FROM "+table(table)+" WHERE "+where;
        try(PreparedStatement p=c.prepareStatement(query)){
            int n=1;if(update)for(int i=0;i<table.columns.size();i++)bind(p,n++,table,table.columns.get(i),change.after.get(i));
            if(table.keyless()){requireRowId(change.rowId);p.setString(n,change.rowId);}else for(String key:keys(table)){int i=table.column(key);Cell cell=change.before.get(i);if(cell.value==null)throw new IllegalArgumentException("IDENTITY_IS_NULL");bind(p,n++,table,table.columns.get(i),cell);}
            if(p.executeUpdate()!=1)throw new IllegalStateException("TARGET_ROW_MISSING_OR_AMBIGUOUS");
        }
    }
    @Override public synchronized void apply(long epoch,long sequence,SourceTransaction tx)throws Exception{
        tx.validate();
        RowDelivery.validate(tx, supportsNativeMaintenance());
        if(!settings.generation.equals(tx.streamGeneration))throw new IllegalStateException("STREAM_GENERATION_MISMATCH");String hash=Codec.sha256(Codec.encode(tx));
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
                        var profile = nativeMaintenance().truncateProfile();
                        String approval = change.attributes.get(profile.approvalKey());
                        if (approval == null) throw profile.failure("_APPROVAL_INVALID");
                        while(index<tx.changes.size()){
                            Change next=tx.changes.get(index);
                            if(next.operation!=Change.Operation.TRUNCATE||!approval.equals(next.attributes.get(profile.approvalKey())))break;
                            index++;
                        }
                        applyApprovedTruncate(c, cp, tx.changes.subList(start, index), profile);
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
    SnapshotCheckpoint snapshotCheckpoint(Connection c,TableSchema table)throws Exception{
        return snapshotCheckpoint(c,table,true);
    }
    private SnapshotCheckpoint snapshotCheckpoint(Connection c,TableSchema table,boolean lock)throws Exception{
        var layout=routing.shards(table);
        if(layout!=null)new JdbcHashShards(settings).verify(c,table.id,route(table),layout);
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
        boolean precreateOwnership=sqlTarget!=null&&sqlTarget.precreatesBaselineOwnership();
        boolean sessionLockedBaseline=sqlTarget!=null&&sqlTarget.supportsSessionLockedBaseline();
        if(((dialect==null||!dialect.supportsExistingBaseline())&&!JdbcTargets.legacyExistingStructure(settings.product, settings.productId())
                &&!JdbcVendorProfiles.allowsLegacyBaseline(settings.productId())&&!precreateOwnership&&!sessionLockedBaseline&&!usesNativeCompatibilityCatalog()&&!usesSessionWriter()&&!nativeBaseline())||settings.existingForeignKeys
                ||settings.uniquePolicy!=UniquePolicy.DOWNGRADE_BUSINESS)
            throw new IllegalArgumentException("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE");
        var selected=sourceTables.stream().filter(this::includes).sorted(Comparator.comparing(this::table)).toList();
        if(selected.isEmpty())throw new IllegalStateException("TARGET_BASELINE_TABLE_REQUIRED");
        try(Connection c=connect(); RepairConnectionGuard guard=new RepairConnectionGuard(c,600000)){
            var precreatedOwnershipSchemas=new TreeSet<String>();
            if(nativeBaseline()){
                sqlTarget.requireCurrentReceiptNames(c);
                requireCurrentOwnership(c,settings.metadataSchema);
                TargetOwnership.initialize(c, settings.metadataSchema, true, ownershipTable(), legacyWriter);
            }
            if(precreateOwnership){
                sqlTarget.requireBaselineEngine(c);
                for(TableSchema table:selected){
                    health.check();guard.verify();
                    if(!exists(c,table))throw new IllegalStateException("TARGET_BASELINE_TABLE_MISSING");
                    if(sqlTarget!=null)sqlTarget.projectionPreview(table,settings.acknowledgeTextConversions);
                    precreatedOwnershipSchemas.add(destination(table));
                }
                for(String schema:precreatedOwnershipSchemas){
                    requireCurrentOwnership(c,schema);
                    // Create empty registries before a native DDL statement could commit the baseline transaction.
                    TargetOwnership.initialize(c, schema, true, ownershipTable(), legacyWriter);
                }
            }
            if(catalogNamespace()){
                boundRecoveryLocks(c);
                if(usesSessionWriter())sessionWriter.requireExistingBaseline(c);
                else legacyWriter.existingTables().requireBaselineServer(c);
                for(TableSchema table:selected){
                    health.check();guard.verify();
                    if(!exists(c,table))throw new IllegalStateException("TARGET_BASELINE_TABLE_MISSING");
                    requireCurrentOwnership(c,destination(table));
                    if(!legacyWriter.baseTableExists(c,destination(table),ownershipTable()))
                        TargetOwnership.initialize(c, destination(table), false, ownershipTable(), legacyWriter);
                }
                if(!usesSessionWriter())c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            }
            try (var sessionLocks = usesSessionWriter()
                    ? sessionWriter.lockExistingBaseline(c,selected.stream().map(this::table).toList()) : null) {
                inTransaction(c,()->{
                    if(sessionLocks!=null){
                        sessionLocks.verify();
                        sessionWriter.verifyBaselineControl(c,settings.metadataSchema,metadataName("job"));
                        sessionWriter.verifyBaselineControl(c,settings.metadataSchema,metadataName("table"));
                    }else if(sessionLockedBaseline){
                        sqlTarget.prepareBaselineConnection(c);
                    }else if(precreateOwnership){
                        sqlTarget.verifyBaselineControlTable(c,settings.metadataSchema,metadataName("job"),metadata("job"));
                        sqlTarget.verifyBaselineControlTable(c,settings.metadataSchema,metadataName("table"),metadata("table"));
                        for(String schema:precreatedOwnershipSchemas)
                            sqlTarget.verifyBaselineControlTable(c,schema,ownershipTable(),q(schema)+"."+q(ownershipTable()));
                    }else if(nativeBaseline()){
                        sqlTarget.lockBaselineTable(c,metadataName("job"),metadata("job"));
                        sqlTarget.lockBaselineTable(c,metadataName("table"),metadata("table"));
                        sqlTarget.lockBaselineTable(c,ownershipTable(),q(settings.metadataSchema)+"."+q(ownershipTable()));
                        requireCurrentOwnership(c,settings.metadataSchema);
                    }else if(dialect!=null)dialect.prepareBaseline(c);
                    else if(!catalogNamespace()){
                        try(Statement session=c.createStatement()){
                            session.execute("SET LOCAL statement_timeout = '10min'");
                            if(legacyReceipt!=null)legacyReceipt.configureBaselineLock(session);
                            else if(!usesNativeCompatibilityCatalog()){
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
                        if(sessionLockedBaseline||precreateOwnership){
                            sqlTarget.lockBaselineTable(c,targetName(table),table(table));
                            sqlTarget.verifyBaselineRelation(c,destination(table),targetName(table));
                            validateShape(c,table);
                        }else if(usesSessionWriter()){
                            sessionWriter.verifyBaselineBusiness(c,destination(table),targetName(table));
                            validateShape(c,table);
                        }else if(nativeBaseline()){
                            sqlTarget.lockBaselineTable(c,targetName(table),table(table));
                            validateNativeTable(sqlTarget,table,settings.product,settings.uniquePolicy);
                            validateShape(c,table);
                        }else if(catalogNamespace()){
                            validateShape(c,table);
                            RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),targetName(table));
                            legacyWriter.existingTables().requireBaselineTable(c,destination(table),targetName(table));
                        }else{
                            if (supportsNativeMaintenance()) {
                                nativeMaintenance().lockAndVerifyPlainRelation(c, maintenanceRelation(table));
                            } else {
                                var nativeProfile = JdbcVendorProfiles.pgTarget(settings.productId());
                                PgRelationChecks.catalog(usesNativeCompatibilityCatalog()).lockWithoutDependencies(
                                        c, destination(table), targetName(table), table(table),
                                        nativeProfile != null && nativeProfile.baselineLockNoWait());
                            }
                            validateShape(c,table);
                            if(dialect!=null)dialect.checkBaselineTable(c,destination(table),targetName(table));
                            else PgRelationChecks.catalog(usesNativeCompatibilityCatalog()).requirePlainBaseline(c,destination(table),targetName(table));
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
                            if (bootstrap != null) {
                                initializeOwnership(c,destination(table),false);
                            } else {
                                requireCurrentOwnership(c,destination(table));
                                if(usesSessionWriter())sessionWriter.verifyBaselineControl(c,destination(table),ownershipTable());
                                else if(catalogNamespace())RepairDependencies.verify(c,settings.product,settings.jdbcPolicy,destination(table),ownershipTable());
                                else if(!precreateOwnership&&!nativeBaseline())TargetOwnership.initialize(c, destination(table), false, ownershipTable(), legacyWriter);
                            }
                            TargetOwnership.claim(c,destination(table),targetName(table),settings.pipelineId,settings.id,
                                    settings.generation,ownershipTable());
                            sql(c,"INSERT INTO "+metadata("table")+" (pipeline_id,subscription_id,table_id,schema_version,"
                                            +"schema_hash,snapshot_id,snapshot_state,next_part,row_count,last_part_hash) VALUES (?,?,?,?,?,?,'COMPLETE',?,?,?)",
                                    settings.pipelineId,settings.id,table.id,table.version,Codec.sha256(Codec.encode(table)),
                                    snapshot.snapshotId,snapshot.nextPart,snapshot.rows,lastPartHash);
                        }
                    }
                    health.check();guard.verify();
                    if(sessionLocks!=null)sessionLocks.verify();
                    return null;
                });
            }
        }
        for(TableSchema table:selected)schemas.put(table.id,Codec.decode(Codec.encode(table),TableSchema.class));
    }

    private String compareBaseline(Connection c,Journal journal,TableSchema table,Journal.SnapshotState snapshot,
            SnapshotDispatcher.Health health,RepairConnectionGuard guard)throws Exception{
        var existing = JdbcTargets.legacyExistingTables(settings.product);
        long targetRows = existing != null && existing.lockBaselineRows(settings.productId())
                ? existing.lockAndCount(c, table(table), q(table.primaryKey.getFirst()), guard) : countBaseline(c, table);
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
            int batch=sqlTarget==null?128:sqlTarget.baselineKeyBatch(table.primaryKey.size());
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
        String aggregate=sqlTarget==null?"COUNT(*)":sqlTarget.baselineRowCount();
        try(var query=c.createStatement();var count=query.executeQuery("SELECT "+aggregate+" FROM "+table(table))){
            if(!count.next())throw new IllegalStateException("TARGET_BASELINE_ROW_COUNT_MISMATCH");
            return count.getLong(1);
        }
    }

    private void verifyBaselineRows(Connection c,TableSchema table,List<List<Cell>> source,RepairConnectionGuard guard)throws Exception{
        List<Integer> keys=table.primaryKey.stream().map(table::column).toList();
        String predicate=sqlTarget==null?null:sqlTarget.baselineKeyPredicate(table.primaryKey.stream().map(this::q).toList(),source.size());
        if(predicate==null){
            String names="("+table.primaryKey.stream().map(this::q).collect(Collectors.joining(","))+")";
            String parameters="("+String.join(",",Collections.nCopies(keys.size(),"?"))+")";
            predicate=names+" IN ("+String.join(",",Collections.nCopies(source.size(),parameters))+")";
        }
        Map<String,String> remaining=new HashMap<>();
        var existing = JdbcTargets.legacyExistingTables(settings.product);
        String rowLock = existing != null && existing.lockBaselineRows(settings.productId()) ? existing.baselineRowLock() : "";
        try(var query=c.prepareStatement(validationSql(table)+" WHERE "+predicate+rowLock)){
            query.setFetchSize(8);
            int parameter=1;
            for(List<Cell> row:source){
                if(remaining.put(RowValues.identity(table,row,null),Codec.sha256(RowValues.canonical(table,row)))!=null)
                    throw new IllegalStateException("TARGET_BASELINE_SOURCE_IDENTITY_DUPLICATE");
                for(int key:keys)bind(query,parameter++,table,table.columns.get(key),row.get(key));
            }
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    List<Cell> actual=JdbcTargetRead.readRow(rows,table,settings.product,settings.productId(),dialect,4*1024*1024,guard::verify).values;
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
                writeSnapshotRows(c,table,snapshotId,part);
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
    @Override public Map<String,Object> diagnostics()throws Exception{Map<String,Object> result=new LinkedHashMap<>();result.put("id",id());result.put("consistency",consistency().name());result.put("product",settings.product.genericJdbcProduct()?settings.productId():settings.product.wireId());result.put("checkpoint",checkpoint());result.put("uniquePolicy",settings.uniquePolicy.name());return result;}
    @Override public void close()throws SQLException{if(anchor!=null){anchor.close();anchor=null;}}
}
