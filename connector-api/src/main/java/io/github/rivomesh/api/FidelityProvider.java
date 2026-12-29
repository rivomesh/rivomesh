package io.github.rivomesh.api;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Optional facet of a pairing or provider. Empty means unknown, never exact. */
@FunctionalInterface
public interface FidelityProvider {
    Optional<Description> describe(Scope scope);

    /** Optional facet on an installed read-only target advisor. A binding belongs to
     * one inspection only. Scope identities must be observed, not copied from a client. */
    interface Inspector {
        Optional<Binding> bind(TargetPreflightAdvisor.Task task, TargetPreflightAdvisor.Target target,
                               List<ConversionPlan> conversions);
    }

    record Binding(Scope source, Scope target, FidelityProvider reader, FidelityProvider writer,
                   FidelityProvider comparator, String rulesVersion) {
        public Binding {
            Objects.requireNonNull(source);
            Objects.requireNonNull(target);
            Objects.requireNonNull(reader);
            Objects.requireNonNull(writer);
            Objects.requireNonNull(comparator);
            require(rulesVersion);
        }
    }

    enum Grade { EXACT, LOSSLESS, CONDITIONAL, LOSSY, UNSUPPORTED, UNKNOWN, NOT_APPLICABLE }

    /** A single check on a specific route. Paths and route identifiers are opaque. */
    record Check(String route, String fieldPath, String stage, String dimension) {
        public Check { require(route, fieldPath, stage, dimension); }
    }

    record Claim(Grade grade, String reason, String remedy, List<String> conditions) {
        public Claim {
            Objects.requireNonNull(grade);
            require(reason);
            Objects.requireNonNull(remedy);
            conditions = List.copyOf(conditions);
            conditions.forEach(condition -> require(condition));
            if ((grade == Grade.CONDITIONAL) != !conditions.isEmpty())
                throw new IllegalArgumentException("FIDELITY_INVALID_CONDITIONS");
        }
    }

    /** A provider must reevaluate and emit a new claim after proving its conditions. */
    default Optional<Claim> compare(Check check, Description source, Description target) {
        return Optional.empty();
    }

    static Optional<Description> lookup(Object provider, Scope scope) {
        Objects.requireNonNull(scope);
        if (!(provider instanceof FidelityProvider facet)) return Optional.empty();
        return facet.describe(scope).map(description -> {
            if (!scope.equals(description.scope())) throw new IllegalStateException("FIDELITY_SCOPE_MISMATCH");
            return description;
        });
    }

    record Scope(String product, String version, String dialect, String topology,
                 String stableResourceId, String revision) {
        public Scope {
            require(product, version, dialect, topology, stableResourceId, revision);
        }
    }

    record Description(int version, Scope scope, Descriptor root) {
        public Description {
            if (version != 1) throw new IllegalArgumentException("FIDELITY_VERSION_UNSUPPORTED");
            Objects.requireNonNull(scope);
            Objects.requireNonNull(root);
        }
    }

    /** Provider-owned vocabulary. Parameter values retain their original spelling.
     * Ordered children may repeat names. An empty name is valid for anonymous nodes. */
    record Descriptor(String shape, String name, String nativeDefinition, String logicalType,
                      Map<String, String> parameters, List<Descriptor> children, String encoding) {
        public Descriptor {
            require(shape, nativeDefinition, logicalType, encoding);
            Objects.requireNonNull(name);
            parameters = Map.copyOf(parameters);
            children = List.copyOf(children);
        }
    }

    private static void require(String... parts) {
        for (String part : parts) {
            if (part == null || part.isBlank()) throw new IllegalArgumentException("FIDELITY_INCOMPLETE_DESCRIPTOR");
        }
    }
}
