package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Read safe identity evidence from the same V1 files with the old and replacement runtime JARs. */
public final class NativeSnapshotLegacyIdentity {
    private NativeSnapshotLegacyIdentity() {}

    public static void main(String[] paths) throws Exception {
        var evidence = new LinkedHashMap<String, Map<String, Object>>();
        for (String path : paths) {
            var config = PipelineConfig.load(Path.of(path));
            evidence.put(config.pipelineId, Map.of(
                    "fingerprint", config.fingerprint(),
                    "sourceProduct", config.effectiveSourceType(),
                    "targets", config.targets.stream().map(target -> Map.of(
                            "id", target.id,
                            "product", target.productId(),
                            "mode", target.effectiveSyncMode().name())).toList(),
                    "journalMode", config.journal.mode,
                    "journalNamespace", config.journal.namespace));
        }
        System.out.println(Codec.encode(evidence));
    }
}
