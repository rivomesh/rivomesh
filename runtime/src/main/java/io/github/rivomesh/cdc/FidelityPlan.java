package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.api.ReplicationProfile.ChangeOperation;
import io.github.rivomesh.cdc.FidelityPolicy.Requirement;

import java.util.*;

/** Read-only negotiation. Only the reference, never provider objects or connection settings, is persisted. */
public final class FidelityPlan {
    public enum Policy {
        AUTO, STRICT_NATIVE, LOSSLESS;

        public Policy resolve(String source, String target) {
            if (this != AUTO) return this;
            return source.equals(target) ? STRICT_NATIVE : LOSSLESS;
        }
    }

    /** Provenance belongs to the controller, never to a client-supplied task document. */
    public enum Origin {
        CREATE, IMPORT, EDIT_DRAFT, EDIT, RESTORE;

        public boolean draft() { return this == CREATE || this == IMPORT || this == EDIT_DRAFT; }
    }

    public record Reference(int version, String digest) {
        public Reference {
            if (version != 1 || digest == null || !digest.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("FIDELITY_PLAN_REFERENCE_INVALID");
        }

        public void verify(FidelityPlan live) {
            if (!equals(live.reference())) throw new IllegalStateException("FIDELITY_PLAN_CHANGED");
        }
    }

    /** Supplied by the host from the selected profile, never inferred from available provider claims. */
    public record Route(String targetId, String captureRoute, String handoff, String applyMode,
                        String contract, String rulesVersion, Policy policy,
                        List<ChangeOperation> captured, List<ChangeOperation> applied,
                        List<Requirement> requirements) {
        public Route {
            for (var part : List.of(targetId, captureRoute, handoff, applyMode, contract, rulesVersion))
                if (part.isBlank()) throw new IllegalArgumentException("FIDELITY_ROUTE_INVALID");
            Objects.requireNonNull(policy);
            captured = captured.stream().distinct().sorted().toList();
            applied = applied.stream().distinct().sorted().toList();
            requirements = List.copyOf(requirements);
            if (requirements.stream().anyMatch(r -> !r.check().route().equals(captureRoute)))
                throw new IllegalArgumentException("FIDELITY_ROUTE_MISMATCH");
        }
    }

    public record Input(Route route, Scope source, Scope target, Object reader, Object writer, Object pairing) {}

    private record Target(Route route, Scope source, Scope target, Description input, Description output,
                          Policy policy, FidelityPolicy.Assessment assessment) {}

    private final SortedMap<String, Target> targets;
    private final String digest;

    private FidelityPlan(SortedMap<String, Target> targets) {
        this.targets = Collections.unmodifiableSortedMap(targets);
        // Stream the same ordered JSON as Codec.encode, even for catalogs beyond the preview limit.
        try {
            var hash = java.security.MessageDigest.getInstance("SHA-256");
            try (var writer = new java.io.OutputStreamWriter(
                    new java.security.DigestOutputStream(java.io.OutputStream.nullOutputStream(),hash),
                    java.nio.charset.StandardCharsets.UTF_8)) {
                Codec.JSON.writeValue(writer,this.targets);
            }
            digest = HexFormat.of().formatHex(hash.digest());
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("FIDELITY_PLAN_ENCODING_FAILED",e);
        }
    }

    public static FidelityPlan inspect(Set<String> expectedTargets, List<Input> inputs) {
        var targets = new TreeMap<String, Target>();
        for (var input : inputs) {
            var route = input.route();
            var source = FidelityProvider.lookup(input.reader(), input.source());
            var target = FidelityProvider.lookup(input.writer(), input.target());
            var policy = route.policy().resolve(input.source().product(), input.target().product());
            var claims = new HashMap<Check, Claim>();
            var checks = new ArrayList<>(route.requirements());
            if (source.isPresent() && target.isPresent() && input.pairing() instanceof FidelityProvider pairing) {
                for (var item : checks) if (item.required())
                    pairing.compare(item.check(), source.get(), target.get()).ifPresent(c -> claims.put(item.check(), c));
            }
            for (var operation : route.captured()) {
                if (route.applied().contains(operation)) continue;
                var check = new Check(route.captureRoute(), "$", "TARGET_APPLY", operation.name());
                checks.removeIf(item -> item.check().equals(check));
                checks.add(new Requirement(check, null));
                claims.put(check, new Claim(Grade.UNSUPPORTED, "FIDELITY_OPERATION_UNSUPPORTED",
                        "REQUIRE_TARGET_OPERATION", List.of()));
            }
            var result = new Target(route, input.source(), input.target(), source.orElse(null), target.orElse(null),
                    policy, FidelityPolicy.evaluate(checks, claims));
            if (targets.putIfAbsent(route.targetId(), result) != null)
                throw new IllegalArgumentException("FIDELITY_DUPLICATE_TARGET");
        }
        if (targets.isEmpty() || !expectedTargets.equals(targets.keySet()))
            throw new IllegalArgumentException("FIDELITY_TARGET_SET_MISMATCH");
        return new FidelityPlan(targets);
    }

    public FidelityPolicy.Assessment assessment(String targetId) { return targets.get(targetId).assessment(); }
    public Policy policy(String targetId) { return targets.get(targetId).policy(); }

    public Description output(String targetId) {
        if (!admitted()) throw new IllegalStateException("FIDELITY_PLAN_BLOCKED");
        return Objects.requireNonNull(targets.get(targetId).output(),"FIDELITY_INSPECTION_REQUIRED");
    }

    public String digest() { return digest; }

    public boolean admitted() {
        return targets.values().stream().allMatch(target -> target.policy() == Policy.STRICT_NATIVE
                ? target.assessment().exact() : target.assessment().lossless());
    }

    /** A blocked destination cannot yield an activatable plan for the other destinations. */
    public Reference reference() {
        if (!admitted()) throw new IllegalStateException("FIDELITY_PLAN_BLOCKED");
        return new Reference(1, digest());
    }
}
