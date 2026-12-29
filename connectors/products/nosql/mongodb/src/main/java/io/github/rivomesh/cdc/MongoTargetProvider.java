package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.ReplicationProfile;

/** MongoDB 8.0 replica-set destination with majority-committed document receipts. */
public final class MongoTargetProvider implements StatefulTargetProvider, ReplicationProfile.KeyedTarget {
    @Override public Profile profile() {
        return new Profile("MONGODB", "MONGODB_TARGET_V1", Kind.DOCUMENT);
    }

    @Override public void validateTask(io.github.rivomesh.api.TaskScope.Target scope) {
        if (!profile().product().equals(scope.sourceProduct())) {
            StatefulTargetProvider.super.validateTask(scope);
            return;
        }
        if (scope.mode()==io.github.rivomesh.api.TaskScope.Mode.INCREMENTAL_ONLY || !scope.downgradeBusinessUnique()
                || scope.reuseBusinessStructure() || scope.hasCustomRoutes() || scope.managedJournal())
            throw new IllegalArgumentException("MONGODB_TARGET_PROFILE_UNSUPPORTED");
    }

    @Override public void validateEndpoint(String endpoint) {
        MongoTransactionalSink.validateEndpoint(endpoint);
    }

    @Override public void validateSettings(Settings settings, int snapshotRows) {
        String endpoint = settings.login().endpoint();
        validateEndpoint(endpoint);
        String database = MongoConnections.address(endpoint).getDatabase();
        if (settings.mappings().size() != 1 || !settings.mappings().containsValue(database)
                || !MongoConnections.applicationCollection(settings.metadataNamespace()))
            throw new IllegalArgumentException("MONGODB_TARGET_DATABASE_MAPPING_REQUIRED");
    }

    @Override public void validateTable(Settings settings, TableSchema table) {
        MongoTransactionalSink.validateTable(settings, table);
    }

    @Override public String columnType(TableSchema.Column column) {
        return MongoSinkRows.type(column);
    }

    @Override public String probe(Settings settings) throws SyncFailure {
        return MongoTransactionalSink.check(settings);
    }

    @Override public SinkAdapter open(Settings settings, Authority authority, boolean allowBootstrap) {
        return new MongoTransactionalSink(settings, authority, allowBootstrap);
    }
}
