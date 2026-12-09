package io.github.rivomesh;

import io.github.rivomesh.api.HistoricalStartProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;

/** Compatibility with the original top-level GTID task option. */
public final class MysqlFlatHistoricalStart implements HistoricalStartProvider.FlatOption {
    @Override public String sourceType() { return "MYSQL"; }
    @Override public String property() { return "mysqlStartGtidSet"; }
    @Override public String unsupportedProfileCode() { return "MYSQL_HISTORICAL_START_UNSUPPORTED_PROFILE"; }

    @Override public String normalize(String value, String topology, String expectedVersion, boolean incrementalMessageTargets) {
        if (!versionSupported(expectedVersion) || !incrementalMessageTargets)
            throw new IllegalArgumentException(unsupportedProfileCode());
        return "GROUP_REPLICATION".equals(topology)
                ? MysqlHistoricalStart.groupSet(value)
                : MysqlHistoricalStart.prefix(value).set();
    }

    @Override public String expectedVersionFromObservation(String version) {
        return versionSupported(version) ? "8.4" : null;
    }

    private static boolean versionSupported(String version) {
        return version != null && version.matches("8[.]4(?:[.][0-9]{1,3})?");
    }

    @Override public SourcePosition prove(SourceAdapter source, String value, SourcePosition beforeDiscovery) throws Exception {
        return source.proveHistoricalStart(value, beforeDiscovery);
    }
}
