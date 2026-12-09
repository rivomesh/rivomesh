package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.platform.TaskService;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

/** Read safe identity evidence from the same V1 files with the old and replacement runtime JARs. */
public final class NativeSnapshotLegacyIdentity {
    private NativeSnapshotLegacyIdentity() {}

    public static void main(String[] paths) throws Exception {
        if (paths.length > 0 && "--check-errors".equals(paths[0])) {
            var codes = new ArrayList<Map<String, String>>();
            for (int i = 1; i < paths.length; i++) {
                try {
                    PipelineConfig.load(Path.of(paths[i]));
                    throw new AssertionError("Expected invalid configuration: " + paths[i]);
                } catch (IllegalArgumentException | IllegalStateException invalid) {
                    codes.add(Map.of("configCode", invalid.getMessage(), "publicCode", TaskService.safeCode(invalid)));
                }
            }
            System.out.println(Codec.encode(codes));
            return;
        }
        boolean includeConnectorKinds = paths.length > 0 && "--include-connector-kinds".equals(paths[0]);
        var evidence = new LinkedHashMap<String, Map<String, Object>>();
        for (int i = includeConnectorKinds ? 1 : 0; i < paths.length; i++) {
            var config = PipelineConfig.load(Path.of(paths[i]));
            var identity = new LinkedHashMap<String, Object>(Map.of(
                    "fingerprint", config.fingerprint(),
                    "sourceProduct", config.effectiveSourceType(),
                    "targets", config.targets.stream().map(target -> Map.of(
                            "id", target.id,
                            "product", target.productId(),
                            "mode", target.effectiveSyncMode().name())).toList(),
                    "journalMode", config.journal.mode,
                    "journalNamespace", config.journal.namespace));
            if (includeConnectorKinds) {
                identity.put("sourceConnectorKind", config.source.connectorKind);
                identity.put("targetConnectorKinds", config.targets.stream().map(target -> target.connectorKind).toList());
            }
            evidence.put(config.pipelineId, identity);
        }
        System.out.println(Codec.encode(evidence));
    }
}
