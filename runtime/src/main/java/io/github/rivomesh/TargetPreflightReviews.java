package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.TargetPreflightAdvisor;
import io.github.rivomesh.api.TargetPreflightAdvisor.*;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcTargetPairings;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.api.FidelityProvider.Inspector;
import io.github.rivomesh.cdc.IndexPolicy;
import io.github.rivomesh.cdc.TableRouting;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** Binds a product's read-only preflight to validated task routes and connections. */
public final class TargetPreflightReviews {
    private static final List<TargetPreflightAdvisor> ADVISORS = ServiceLoader.load(TargetPreflightAdvisor.class).stream()
            .map(ServiceLoader.Provider::get).peek(advisor -> ConnectorProtocol.SPI.requireSupported(advisor.spiVersion()))
            .toList();

    private TargetPreflightReviews() {}

    static List<Inspector> inspectors(PipelineConfig config) {
        var matches = new java.util.LinkedHashSet<Inspector>();
        for (var advisor : ADVISORS) if (advisor instanceof Inspector inspector) matches.add(inspector);
        for (var target : config.targets) {
            var pairing = JdbcTargetPairings.find(config.effectiveSourceType(),target.productId());
            if (pairing instanceof Inspector inspector) matches.add(inspector);
        }
        return List.copyOf(matches);
    }

    static Task task(PipelineConfig config, Object opened) {
        return new BoundTask(config, opened instanceof SourceAdapter reader ? reader : null);
    }

    static void inspect(PipelineConfig config, List<TableSchema> tables, Map<String, Object> result) {
        var task = new BoundTask(config);
        for (var advisor : ADVISORS) result.putAll(advisor.inspect(task, tables));
    }

    static void requireCliAdmission(Map<String, Object> result) {
        for (var advisor : ADVISORS) {
            String code = advisor.cliBlock(result);
            if (code != null) throw new IllegalStateException(code);
        }
    }

    public static final class Tasks implements TargetPreflightAdvisor.Tasks {
        @Override public Task load(Path path) throws Exception { return new BoundTask(PipelineConfig.load(path)); }
    }

    public static Target target(PipelineConfig.Target target) { return new BoundTarget(target); }

    private record BoundTask(PipelineConfig config, SourceAdapter openedSource) implements Task {
        BoundTask(PipelineConfig config) { this(config,null); }
        @Override public String connectionRevision() {
            return config.connectionBindings == null ? "DIRECT" : Codec.sha256(Codec.encode(config.connectionBindings));
        }
        @Override public String sourceProduct() { return config.effectiveSourceType(); }
        @Override public boolean inlineIndexMetadata() { return DatabaseSources.legacyFlat(sourceProduct()); }
        @Override public boolean configuredCatalog() { return DatabaseSourceV1.ownsOptions(sourceProduct()); }
        @Override public List<Target> targets() { return config.targets.stream().map(TargetPreflightReviews::target).toList(); }
        @Override public io.github.rivomesh.cdc.SourceAdapter openSource(String generation) throws Exception {
            return PipelineSources.open(config, generation);
        }
    }

    private static final class BoundTarget implements Target {
        private final PipelineConfig.Target target;
        private TableRouting routing;

        private BoundTarget(PipelineConfig.Target target) { this.target = target; }

        @Override public String id() { return target.id; }
        @Override public String product() { return target.productId(); }
        @Override public String engine() { return target.product == null ? null : target.product.wireId(); }
        @Override public boolean compatibilityCatalog() { return target.product != null && target.product.nativeCompatibilityCatalog(); }
        @Override public boolean snapshotOnly() { return target.effectiveSyncMode() == PipelineConfig.SyncMode.SNAPSHOT_ONLY; }
        @Override public String metadataSchema() { return target.metadataSchema; }

        private TableRouting routing() {
            if (routing == null) routing = target.routing();
            return routing;
        }

        @Override public void verifyRoutes(List<TableSchema> tables) { routing().verify(tables); }

        @Override public Destination resolve(TableSchema table) {
            var destination = routing().resolve(table);
            return destination == null ? null : new Destination(destination.namespace(), destination.table());
        }

        @Override public List<IndexDecision> indexes(TableSchema table) {
            return IndexPolicy.plan(table, target.product, target.uniquePolicy).stream()
                    .map(index -> new IndexDecision(index.sourceName, index.targetName, index.action,
                            index.reason, index.unique, index.columns)).toList();
        }

        @Override public Connection open(Map<String, String> properties) throws SQLException {
            return JdbcConnections.open(PipelineConfig.driver(target.product), target.url, target.username,
                    target.password, properties);
        }
    }
}
