package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetPairing;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

public final class JdbcTargetPairings {
    private record Pair(String source, String target) {}

    private static final class Installed {
        private static final Map<Pair, JdbcTargetPairing> PAIRINGS = load();
    }

    private JdbcTargetPairings() {}

    public static JdbcTargetPairing find(String source, String target) {
        return Installed.PAIRINGS.get(new Pair(source, target));
    }

    public static java.util.List<String> nativeTargets(String source) {
        return Installed.PAIRINGS.entrySet().stream()
                .filter(e -> source.equals(e.getKey().source()) && e.getValue() instanceof JdbcTargetPairing.NativePlan)
                .map(e -> e.getKey().target()).sorted().toList();
    }

    private static Map<Pair, JdbcTargetPairing> load() {
        var result = new HashMap<Pair, JdbcTargetPairing>();
        for (var provider : ServiceLoader.load(JdbcTargetPairing.class)) {
            if (!MessageConnectors.productId(provider.sourceProduct()) || provider.targetProducts().isEmpty())
                throw new IllegalStateException("JDBC_TARGET_PAIRING_INVALID");
            for (var target : provider.targetProducts()) {
                var pair = new Pair(provider.sourceProduct(), target);
                if (!MessageConnectors.productId(target) || result.putIfAbsent(pair, provider) != null)
                    throw new IllegalStateException("JDBC_TARGET_PAIRING_INVALID");
            }
        }
        return Map.copyOf(result);
    }
}
