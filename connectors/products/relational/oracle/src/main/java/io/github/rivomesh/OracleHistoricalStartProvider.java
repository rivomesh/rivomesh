package io.github.rivomesh;

import io.github.rivomesh.api.HistoricalStartProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Map;

public final class OracleHistoricalStartProvider implements HistoricalStartProvider {
    @Override public String sourceType() { return OracleSourceProvider.PRODUCT; }

    private static OracleCdcSource capture(SourceAdapter source) {
        if (!(source instanceof OracleCdcSource oracle)) throw new IllegalArgumentException("HISTORICAL_START_SOURCE_MISMATCH");
        return oracle;
    }

    @Override public SourcePosition prove(SourceAdapter source) throws Exception {
        return capture(source).proveHistoricalStart();
    }

    @Override public Map<String, Object> preview(SourceAdapter source, boolean explicitlyConfigured, List<TableSchema> tables)
            throws Exception {
        if (explicitlyConfigured) return Map.of("oracleHistoricalStart", prove(source).getPayload().get("scn"));
        if (tables.stream().allMatch(table -> !table.keyless())) return Map.of("oracleStartCut", capture(source).prepareHistoricalStart());
        return Map.of();
    }
}
