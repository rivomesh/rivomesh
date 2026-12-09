package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.HistoricalStartProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;

public final class SqlServerHistoricalStartProvider implements HistoricalStartProvider {
    @Override public String sourceType() { return "SQLSERVER"; }

    @Override public SourcePosition prove(SourceAdapter source) throws Exception {
        if (!(source instanceof SqlServerCdcSource capture))
            throw new IllegalArgumentException("HISTORICAL_START_SOURCE_MISMATCH");
        return capture.proveHistoricalStart();
    }
}
