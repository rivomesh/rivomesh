package io.github.rivomesh;

import io.github.rivomesh.api.HistoricalStartProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;

/** PostgreSQL prepared-slot origin with a fixed system identity, timeline and confirmed LSN. */
public final class PostgresHistoricalStartProvider implements HistoricalStartProvider {
    @Override public String sourceType() { return PostgresSourcePosition.TYPE; }

    @Override public SourcePosition prove(SourceAdapter source) throws Exception {
        if (!(source instanceof PostgresqlCdcSource postgres))
            throw new IllegalArgumentException("HISTORICAL_START_SOURCE_MISMATCH");
        return postgres.proveHistoricalStart();
    }
}
