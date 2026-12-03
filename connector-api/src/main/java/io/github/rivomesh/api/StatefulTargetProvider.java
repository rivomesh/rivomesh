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
    void validateEndpoint(String endpoint);
    void validateSettings(Settings settings, int snapshotRows);
    void validateTable(Settings settings, TableSchema table);
    String columnType(TableSchema.Column column);
    String probe(Settings settings) throws Exception;
    SinkAdapter open(Settings settings, Authority authority, boolean allowBootstrap) throws Exception;
}
