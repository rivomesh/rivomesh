package io.github.rivomesh;

import io.github.rivomesh.cdc.AnalyticalConnectionV1;
import io.github.rivomesh.cdc.AnalyticalJdbcProfile;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.Set;

/** Binds the stored V1 coordinator snapshot settings to the JDBC connector. */
final class VendorJdbcSnapshotSource {
    private VendorJdbcSnapshotSource() {}

    static boolean supports(String type) {
        return AnalyticalConnectionV1.uses(type,
                AnalyticalConnectionV1.Transport.PG_MPP);
    }

    static void validate(PipelineConfig config) {
        var source = config.source;
        String type = config.effectiveSourceType();
        if (source.jdbc == null || source.jdbc.url == null || source.database == null || source.database.isBlank()
                || source.username == null || source.username.isBlank() || source.clusterId == null
                || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty() || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException(type + "_SOURCE_CONFIGURATION_INVALID");
        var product = TargetProduct.fromName(type);
        PipelineConfig.url(product, source.jdbc.url);
        AnalyticalJdbcProfile.mpp(type);
        if (!config.onlySnapshots()) JdbcOutboxSource.validateScope(config.databases,config.sourceTables);
    }

    static SourceAdapter open(PipelineConfig config) throws Exception {
        var source = config.source;
        String type = config.effectiveSourceType();
        var settings = new CoordinatedJdbcSnapshot.Settings(type, PipelineConfig.driver(TargetProduct.fromName(type)),
                source.jdbc.url, source.username, source.password, source.database, source.clusterId,
                config.databases, config.sourceTables);
        var snapshot = new CoordinatedJdbcSnapshot(settings, AnalyticalJdbcProfile.mpp(type), JdbcConnections::open);
        return config.onlySnapshots() ? snapshot : snapshot.withTransactionalOutbox(config.maxTransactionRows);
    }
}
