package io.github.rivomesh.example.clickhouse;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.cdc.ClickHouseTargetProvider;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** An independently packaged, single-server ClickHouse Atomic profile. */
public final class AtomicClickHouseProvider implements AnalyticalTargetProvider {
    private static final String PRODUCT = "RIVOMESH_CH_ATOMIC";
    private static final String VERIFIED_VERSION = "25.8.33.6";
    private final ClickHouseTargetProvider protocol = new ClickHouseTargetProvider();

    @Override public Profile profile() {
        return new Profile(PRODUCT, "ClickHouse Atomic Profile", "CLICKHOUSE_ATOMIC_25_8_V1", Engine.CLICKHOUSE,
                "META-INF/rivomesh/clickhouse-atomic/logo.png",
                List.of(new ConnectorProvider.Option("indexPolicy", "Index policy (NONE or DATA_SKIPPING)",
                        "索引策略（NONE 或 DATA_SKIPPING）", true, "NONE", true)));
    }

    @Override public String endpointExample() { return "http://db.example:8123"; }

    @Override public void validateLogin(Login login) { protocol.validateLogin(login); }

    @Override public void validateOptions(Map<String,String> options) {
        if (!Set.of("NONE", "DATA_SKIPPING").contains(options.getOrDefault("indexPolicy", "")))
            throw new IllegalArgumentException("CLICKHOUSE_ATOMIC_INDEX_POLICY_INVALID");
    }

    @Override public String columnType(TableSchema.Column column) { return protocol.columnType(column); }

    @Override public JsonNode indexPlan(TableSchema table, Settings settings) {
        return protocol.indexPlan(table, transport(settings));
    }

    @Override public Map<String,Object> probe(Settings settings) throws Exception {
        var observed = protocol.probe(transport(settings));
        if (!VERIFIED_VERSION.equals(observed.get("version")))
            throw new IllegalStateException("CLICKHOUSE_ATOMIC_VERSION_UNSUPPORTED");
        return observed;
    }

    @Override public ConfirmedPublisher open(Settings settings) throws Exception {
        probe(settings);
        return protocol.open(transport(settings));
    }

    private Settings transport(Settings settings) {
        validateOptions(settings.options());
        return new Settings(settings.login(), settings.pipelineId(), settings.subscriptionId(), settings.generation(),
                settings.fingerprint(), settings.metadataNamespace(), settings.mappings(), settings.routing(),
                settings.rowEncoder(), Map.of("secondaryIndexes", settings.options().get("indexPolicy"),
                        "keeperReplicas", "0"));
    }
}
