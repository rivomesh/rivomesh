package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider.SourceCondition;
import io.github.rivomesh.api.JdbcWorkspaceProvider.SourceReadiness;
import io.github.rivomesh.api.FrozenSource;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.RetainedCaptureArchive;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.MysqlVariantProfile;
import io.github.rivomesh.cdc.MysqlWireProfiles;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.Predicate;

public final class MysqlSourceProvider implements DatabaseSourceProvider.LegacyFlat<MysqlCaptureSettings>,
        FrozenSource.Provider<MysqlCaptureSettings> {
    private static final FailureEvidence<MysqlQueryEvidence> QUERY = new FailureEvidence<>(
            MysqlQueryEvidence.FAILURE_CODE, "mysql_query_failure", "blockedMysqlQueryEvent", "MYSQL_QUERY_EVIDENCE",
            MysqlQueryEvidence.class, 4096, "protocol", "MYSQL_BINLOG_QUERY_V1",
            MysqlQueryEvidence::binds, MysqlQueryEvidence::failedQuery);

    private static final SavedSourceBinding SAVED_BINDING = new MysqlSavedSourceBinding();
    private static final RecoveryCatalog RECOVERY = new RecoveryCatalog("CURRENT_MYSQL_CATALOG_VS_JOURNAL",
            null, List.of(), Set.of());

    @Override public CompatibleSnapshot compatibleSnapshot(String product) {
        if (!MysqlWireProfiles.legacy(product) && !MysqlVariantProfile.known(product)) return null;
        return new CompatibleSnapshot() {
            @Override public String captureLabel() {
                if (product.equals("TIDB")) return "TICDC_OR_OUTBOX";
                if (product.equals("OCEANBASE")) return "OBCDC_OR_OUTBOX";
                return product.equals("MARIADB") ? "BINLOG_OR_OUTBOX" : changeProtocol();
            }
            @Override public String changeProtocol() {
                return Set.of("MARIADB","TIDB","OCEANBASE").contains(product) ? "TRANSACTIONAL_OUTBOX_V1" : null;
            }
            @Override public java.util.Map<String,Factory> captureFactories() {
                if (changeProtocol()==null) return java.util.Map.of();
                Factory outbox = c -> changes(c.settings(),c.journalNamespace(),c.maxRows(),"TRANSACTIONAL_OUTBOX");
                if (product.equals("TIDB")) return java.util.Map.of("TRANSACTIONAL_OUTBOX",outbox,
                        "TICDC_OPEN_V1", c -> new TiCdcSource((MysqlCatalogSnapshot)open(c.settings(),c.journalNamespace()),c));
                if (!product.equals("MARIADB")) {
                    var routes = new java.util.HashMap<>(MysqlWireProfiles.require(product).nativeCaptureFactories());
                    if (routes.put("TRANSACTIONAL_OUTBOX", outbox) != null) throw new IllegalStateException("DUPLICATE_CAPTURE_ROUTE");
                    return java.util.Map.copyOf(routes);
                }
                return java.util.Map.of("TRANSACTIONAL_OUTBOX",outbox,"TRANSACTION_LOG",
                        c -> changes(c.settings(),c.journalNamespace(),c.maxRows(),"TRANSACTION_LOG"));
            }
            @Override public SourceAdapter openChanges(SourceSettings settings,String namespace,int maxRows) throws Exception {
                return changes(settings,namespace,maxRows,null);
            }
            private SourceAdapter changes(SourceSettings settings,String namespace,int maxRows,String route) throws Exception {
                if (changeProtocol()==null) throw new IllegalArgumentException("CATALOG_SOURCE_SNAPSHOT_ONLY");
                var catalog=(MysqlCatalogSnapshot)open(settings,namespace);
                if(product.equals("MARIADB") && !"TRANSACTIONAL_OUTBOX".equals(route)){
                    try {
                        var nativeLog=MariaRowLog.openConfigured(catalog,settings,maxRows);
                        if(nativeLog!=null)return nativeLog;
                        if(route!=null)throw new IllegalStateException("CAPTURE_ROUTE_UNAVAILABLE");
                    } catch(Exception failure) {
                        try { catalog.close(); } catch(Exception close) { failure.addSuppressed(close); }
                        throw failure;
                    }
                }
                return new JdbcOutboxSource(catalog,settings.clusterId(),maxRows,catalog::begin,
                        (db,t)->catalog.describe(db,t.database,t.name),MysqlTableRows::quote,
                        MysqlTableRows::readColumns,MysqlTableRows::jdbc,true);
            }
            @Override public void requireInstalled() {
                if (MysqlWireProfiles.legacy(product)) MysqlWireProfiles.require(product);
            }

            @Override public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
                if (MysqlWireProfiles.legacy(product))
                    return MysqlWireProfiles.require(product).openSnapshot(settings, journalNamespace);
                return new MysqlCatalogSnapshot(product, settings, MysqlVariantProfile.snapshot(product), journalNamespace);
            }

            @Override public Connection openInspection(Login login) throws SQLException {
                return MysqlCatalogSnapshot.open(login);
            }

            @Override public boolean reservedDatabase(String database) {
                return MysqlWireProfiles.legacy(product) && MysqlWireProfiles.require(product).reservedSourceDatabase(database);
            }
        };
    }

    @Override public RecoveryCatalog recoveryCatalog() { return RECOVERY; }

    private static final RetainedCaptureArchive ARCHIVE = new MysqlRetainedCaptureArchive();

    @Override public boolean supportsRetainedTransactionReview() { return true; }
    @Override public RetainedCaptureArchive retainedCaptureArchive() { return ARCHIVE; }

    @Override public boolean permitsTransactionExclusion(TableSchema table) {
        return !table.keyless() && "InnoDB".equals(table.sourceEngine);
    }


    @Override public SavedSourceBinding savedSourceBinding() { return SAVED_BINDING; }

    @Override public CompatibleCapture compatibleCapture(String product) {
        return io.github.rivomesh.cdc.MysqlVariantProfile.supportsChangeCapture(product)
                ? new MysqlCompatibleCapture(product) : null;
    }

    @Override public String serverIdClaimNamespace() { return "mysql-source"; }

    @Override public Set<LegacyTaskFeature> legacyTaskFeatures() {
        return Set.of(LegacyTaskFeature.EXPLICIT_TABLES, LegacyTaskFeature.DEFAULT_TARGET_PAIRING,
                LegacyTaskFeature.HASH_ROUTING, LegacyTaskFeature.AUTOMATIC_FAILOVER, LegacyTaskFeature.WRITER_ASSIGNMENT,
                LegacyTaskFeature.QUALIFIED_PLACEMENT, LegacyTaskFeature.ADOPT_EXISTING_TARGET,
                LegacyTaskFeature.RESTORE_TARGET_UNIQUENESS, LegacyTaskFeature.OFFLINE_TARGET_ADDITION,
                LegacyTaskFeature.COORDINATED_ROUTE_CHANGE);
    }

    @Override public boolean allowsDeliveryTimingPosition() { return true; }

    @Override public Set<String> publicDiagnosticCodes() { return MysqlVariantProfile.publicPrimaryFailures(); }

    @Override public JournalEvidence journalEvidence() { return new JournalEvidence(true, false); }
    @Override public List<FailureEvidence<?>> failureEvidence() { return List.of(QUERY); }

    @Override public List<SourceReadiness> readinessChecks() {
        return List.of(new SourceReadiness("""
                SELECT @@global.log_bin, @@global.binlog_format, @@global.binlog_row_image,
                           @@global.gtid_mode, @@global.enforce_gtid_consistency
                """, List.of(
                new SourceCondition("MYSQL_BINARY_LOG", "MYSQL_BINARY_LOG_ENABLED",
                        "MYSQL_BINARY_LOG_DISABLED", "ENABLE_MYSQL_BINARY_LOG",
                        row -> bool(row, 1)),
                new SourceCondition("MYSQL_ROW_FORMAT", "MYSQL_ROW_FORMAT_OBSERVED",
                        "MYSQL_ROW_FORMAT_MISMATCH", "ENABLE_MYSQL_ROW_FORMAT",
                        row -> equal("ROW", row.getString(2))),
                new SourceCondition("MYSQL_FULL_ROW_IMAGE", "MYSQL_FULL_ROW_IMAGE_OBSERVED",
                        "MYSQL_FULL_ROW_IMAGE_MISMATCH", "ENABLE_MYSQL_FULL_ROW_IMAGE",
                        row -> equal("FULL", row.getString(3))),
                new SourceCondition("MYSQL_GTID", "MYSQL_GTID_AND_CONSISTENCY_ENABLED",
                        "MYSQL_GTID_OR_CONSISTENCY_DISABLED", "ENABLE_MYSQL_GTID",
                        row -> both(equal("ON", row.getString(4)), equal("ON", row.getString(5)))))));
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }

    private static Boolean bool(java.sql.ResultSet row, int index) throws java.sql.SQLException {
        boolean value = row.getBoolean(index);
        return row.wasNull() ? null : value;
    }

    private static Boolean both(Boolean first, Boolean second) {
        if (Boolean.FALSE.equals(first) || Boolean.FALSE.equals(second)) return false;
        return first == null || second == null ? null : Boolean.TRUE;
    }

    @Override public String product() { return "MYSQL"; }

    @Override public void addPositionStatus(SourcePosition position, Map<String, Object> status) {
        status.put("capture_gtid", position.getPayload().get("gtidSet"));
    }

    @Override public SourcePosition legacyStatusPosition(String clusterId, Map<String, Object> status) {
        return new SourcePosition(1, product(), clusterId, Map.of(
                "capturedGtid", String.valueOf(status.get("capture_gtid")),
                "requiredGtid", String.valueOf(status.get("required_gtid"))));
    }

    @Override public boolean coversRetainedPosition(SourcePosition captured, SourcePosition required) {
        return MysqlCdcSource.coversRetainedPosition(captured, required);
    }

    @Override public List<String> workerDependencies() {
        return List.of("com.mysql.cj.jdbc.Driver", "com.github.shyiko.mysql.binlog.BinaryLogClient");
    }

    @Override public ProtocolFailure protocolFailure(Throwable error) {
        if (!(error instanceof com.github.shyiko.mysql.binlog.network.ServerException server)) return null;
        String state = server.getSqlState();
        int code = server.getErrorCode();
        boolean retryable = state != null && state.startsWith("08") || switch (code) {
            case 1040, 1053, 3032, 1158, 1159, 1160, 1161 -> true;
            // A previous dump socket can outlive its lease and briefly collide with the new worker.
            case 1236 -> server.getMessage() != null && server.getMessage().contains("same server_uuid/server_id");
            default -> false;
        };
        return new ProtocolFailure(new java.sql.SQLException("MySQL replication server error", state, code), retryable);
    }

    @Override public Class<MysqlCaptureSettings> settingsType() { return MysqlCaptureSettings.class; }

    @Override public MysqlCaptureSettings settings(JsonNode source, JdbcAccess jdbc, Predicate<SQLException> retryable) {
        var nodes = source.path("nodes");
        var endpoints = new java.util.ArrayList<MysqlCaptureSettings.Endpoint>();
        for (var node : nodes)
            endpoints.add(node.isNull() ? null
                    : new MysqlCaptureSettings.Endpoint(node.path("host").textValue(), node.path("port").intValue()));
        return new MysqlCaptureSettings(source.path("type").asText(product()), source.path("host").textValue(),
                source.path("port").intValue(), source.path("username").textValue(), source.path("password").textValue(),
                source.path("clusterId").textValue(), source.path("topology").textValue(), nodes.isNull() ? null : endpoints,
                source.path("healthCheckMillis").longValue(), source.path("binlogIdleTimeoutMillis").longValue(),
                source.path("serverId").longValue(), source.path("sslMode").textValue(),
                source.path("jdbcOptions").textValue(), source.path("expectedVersion").textValue(), jdbc, retryable);
    }

    @Override public boolean deliveryTimingEvidence(MysqlCaptureSettings settings) {
        return settings.originalTimingProfile();
    }

    @Override public Connection openInspection(MysqlCaptureSettings settings) throws Exception {
        return new SourceSelector(settings).select(null, "").connect();
    }

    @Override public String validate(MysqlCaptureSettings settings, int maximumRows) {
        settings.validate(maximumRows);
        return null;
    }

    @Override public SourceAdapter open(MysqlCaptureSettings settings, Context context) throws Exception {
        return new MysqlCdcSource(settings, new TreeSet<>(context.databases()), context.maximumRows(),
                context.generation(), context.tables());
    }

    @Override public FrozenSource openFrozen(MysqlCaptureSettings settings, SourcePosition required, long maximumMillis)
            throws Exception {
        return new MysqlUniqueFreeze(settings, required, maximumMillis);
    }

    @Override public boolean supportsCommonCutValidation() { return true; }
}
