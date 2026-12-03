package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Map;

/** Native versioned materialization with a durable batch receipt and a host-owned journal. */
public interface AnalyticalTargetProvider {
    enum Engine { DORIS, CLICKHOUSE }

    record Profile(String product, String name, String id, Engine engine, String logoResource,
                   List<ConnectorProvider.Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Login(String endpoint, String username, String credential) {
        @Override public String toString() { return "Analytical target login"; }
    }

    record Settings(Login login, String pipelineId, String subscriptionId, String generation,
                    String fingerprint, String metadataNamespace, Map<String,String> mappings,
                    AnalyticalRouting routing, AnalyticalBaseline.RowEncoder rowEncoder, Map<String,String> options) {
        public Settings {
            mappings = Map.copyOf(mappings);
            options = Map.copyOf(options);
        }
        @Override public String toString() { return "Analytical target settings"; }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();
    void validateLogin(Login login);
    void validateOptions(Map<String,String> options);
    String columnType(TableSchema.Column column);
    default JsonNode indexPlan(TableSchema table, Settings settings) { return null; }
    Map<String,Object> probe(Settings settings) throws Exception;
    ConfirmedPublisher open(Settings settings) throws Exception;
}
