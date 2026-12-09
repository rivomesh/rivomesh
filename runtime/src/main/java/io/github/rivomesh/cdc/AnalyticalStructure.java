package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import java.util.List;
import java.util.Map;

/** Live catalog reads through the installed target provider. */
public final class AnalyticalStructure {
    private AnalyticalStructure() {}

    public static List<String> tables(PipelineConfig.Target target, String namespace, String after, int limit) throws Exception {
        if (CatalogSnapshots.hasCatalogTargetProfile(target.productId())) {
            var login = NativeSnapshots.login(target.url, target.username, target.password);
            return CatalogSnapshots.target(target.productId()).tables(login, target.id != null, namespace, after, limit);
        }
        return AnalyticalTargets.operations(target.productId()).tables(PipelineConfig.analyticalLogin(target),
                PipelineConfig.legacyAnalyticalOptions(target), namespace, after, limit);
    }

    public static Map<String,Object> describe(PipelineConfig.Target target, String namespace, String table) throws Exception {
        if (CatalogSnapshots.hasCatalogTargetProfile(target.productId())) {
            var login = NativeSnapshots.login(target.url, target.username, target.password);
            return CatalogSnapshots.target(target.productId()).describe(login, namespace, table);
        }
        return AnalyticalTargets.operations(target.productId()).describe(PipelineConfig.analyticalLogin(target),
                PipelineConfig.legacyAnalyticalOptions(target), namespace, table);
    }
}
