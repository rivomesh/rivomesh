package io.github.rivomesh;

import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.TargetProduct;

/** Projects V1 task fields into the admission SPI. */
public final class TaskScopes {
    private TaskScopes() {}

    public static TaskScope.Source source(PipelineConfig config) {
        return new TaskScope.Source(config.onlySnapshots(), config.maxTransactionRows, config.source.healthCheckMillis,
                config.databases, config.targets.stream().map(target -> target == null ? null : target(config, target)).toList());
    }

    public static boolean coLocatedExternalJournal(PipelineConfig config, String product) {
        return product.equals(config.effectiveSourceType()) && "EXTERNAL".equals(config.journal.mode)
                && product.equals(config.journal.productId())
                && config.targets.stream().allMatch(target -> product.equals(target.productId())
                        && java.util.Objects.equals(config.journal.url, target.url)
                        && java.util.Objects.equals(config.journal.username, target.username));
    }

    public static TaskScope.Target target(PipelineConfig config, PipelineConfig.Target target) {
        var engine = target.product;
        var routes = target.tableRoutes;
        String engineId = (engine == TargetProduct.PROVIDED_STATEFUL || engine == TargetProduct.PROVIDED_LEGACY_MESSAGE || engine == TargetProduct.PG_MPP || engine != null && engine.legacyJdbc()) ? target.productId() : engine == null ? null : engine.wireId();
        if (target.providedJdbc()) engineId = JdbcTargets.require(target.productId()).engineId();
        if (engine == TargetProduct.PROVIDED_ANALYTICAL) {
            var profile = io.github.rivomesh.cdc.AnalyticalTargets.find(target.productId());
            engineId = profile == null ? target.productId() : profile.engineId();
        }
        return new TaskScope.Target(target.productId(), engineId, config.effectiveSourceType(),
                TaskScope.Mode.valueOf(target.effectiveSyncMode().name()),
                target.uniquePolicy == JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS, target.reuseBusinessStructure(),
                target.explicitTablesOnly, routes == null ? null : routes.size(),
                routes != null && routes.stream().anyMatch(rule -> rule != null && rule.sharded()),
                target.existingForeignKeys,
                config.journal.managedWriter || config.journal.splitStoreHandoff || config.journal.replicateLocalJournal,
                engine != null && engine.legacyCatalogVariant(), engine != null && engine.materialized(),
                engine != null && engine.nativeCompatibilityCatalog(), engine != null && engine.mppCatalog(),
                engine != null && engine.messaging(), target.providedNative(), target.providedFile(),
                engine == TargetProduct.PROVIDED_STATEFUL, engine == TargetProduct.PROVIDED_JDBC);
    }
}
