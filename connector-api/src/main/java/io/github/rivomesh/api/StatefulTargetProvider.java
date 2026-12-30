package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A document or key-value target with a native receipt. The host retains journal ownership. */
public interface StatefulTargetProvider {
    String KIND = "STATEFUL";

    enum Kind { KEY_VALUE, DOCUMENT }

    record Profile(String product, String id, Kind kind) {}

    record Login(String endpoint, String username, String credential) {
        @Override public String toString() { return "Stateful target login"; }
    }

    record Settings(Login login, String subscriptionId, String generation, String fingerprint,
                    String metadataNamespace, Map<String, String> mappings) {
        public Settings { mappings = Collections.unmodifiableMap(new LinkedHashMap<>(mappings)); }
        @Override public String toString() { return "Stateful target settings"; }
    }

    /** Journal services needed to fence writes and retain the destination's physical identity. */
    interface Authority {
        String pipelineId();
        void check(long epoch) throws Exception;
        void identity(long epoch, String identity) throws Exception;
        String progress() throws Exception;
        void progress(long epoch, String expected, String confirmed) throws Exception;
        RuntimeException fenced();
        String rowKey(TableSchema table, List<Cell> row, String rowId);
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();
    /** Optional stable address identity for comparing configurations that refer to the same endpoint. */
    default String destinationAddressKey(String endpoint) { return null; }

    void validateEndpoint(String endpoint);

    default void validateTask(TaskScope.Target scope) {
        validateSnapshotTask(this, scope, false);
    }

    /** Same-product replication is opt-in. External providers keep the PostgreSQL-only default. */
    static void validateSnapshotTask(StatefulTargetProvider target, TaskScope.Target scope, boolean allowSameProduct) {
        if (!("POSTGRESQL".equals(scope.sourceProduct()) || allowSameProduct && target.profile().product().equals(scope.sourceProduct()))
                || scope.mode() == TaskScope.Mode.INCREMENTAL_ONLY
                || !scope.downgradeBusinessUnique() || scope.reuseBusinessStructure()
                || scope.hasCustomRoutes() || scope.managedJournal())
            throw new IllegalArgumentException(target.profile().product() + "_TARGET_PROFILE_UNSUPPORTED");
    }
    void validateSettings(Settings settings, int snapshotRows);
    void validateTable(Settings settings, TableSchema table);
    String columnType(TableSchema.Column column);
    String probe(Settings settings) throws Exception;
    SinkAdapter open(Settings settings, Authority authority, boolean allowBootstrap) throws Exception;
}
