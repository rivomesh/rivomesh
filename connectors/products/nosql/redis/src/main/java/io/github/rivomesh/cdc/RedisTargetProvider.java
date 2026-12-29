package io.github.rivomesh.cdc;

import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.ReplicationProfile;

/** AOF-confirmed Redis row keys and a native checkpoint in the same bounded write. */
public final class RedisTargetProvider implements StatefulTargetProvider, ReplicationProfile.KeyedTarget {
    @Override public Profile profile() { return new Profile("REDIS", "REDIS_AOF_V1", Kind.KEY_VALUE); }
    @Override public String destinationAddressKey(String endpoint) {
        return RedisConnections.addressKey(endpoint);
    }

    @Override public void validateTask(io.github.rivomesh.api.TaskScope.Target scope) {
        if (!profile().product().equals(scope.sourceProduct())) {
            StatefulTargetProvider.super.validateTask(scope);
            return;
        }
        if (scope.mode()==io.github.rivomesh.api.TaskScope.Mode.INCREMENTAL_ONLY || !scope.downgradeBusinessUnique()
                || scope.reuseBusinessStructure() || scope.hasCustomRoutes() || scope.managedJournal())
            throw new IllegalArgumentException("REDIS_TARGET_PROFILE_UNSUPPORTED");
    }

    @Override public void validateEndpoint(String endpoint) { RedisKeyValueSink.address(endpoint); }
    @Override public void validateSettings(Settings settings, int snapshotRows) {
        if (snapshotRows > RedisKeyValueSink.MAX_SNAPSHOT_ROWS)
            throw new IllegalArgumentException("REDIS_TARGET_PROFILE_UNSUPPORTED");
        validateEndpoint(settings.login().endpoint());
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace()))
            throw new IllegalArgumentException("REDIS_TARGET_NAMESPACE_REQUIRED");
        RedisKeyValueSink.prefix(settings.mappings().values().iterator().next());
    }
    @Override public void validateTable(Settings settings, TableSchema table) { RedisKeyValueSink.validateTable(table); }
    @Override public String columnType(TableSchema.Column column) { return "JSON string"; }
    @Override public String probe(Settings settings) throws Exception { return RedisKeyValueSink.check(settings); }
    @Override public SinkAdapter open(Settings settings, Authority authority, boolean allowBootstrap) {
        return new RedisKeyValueSink(settings, authority, allowBootstrap);
    }
}
