package io.github.rivomesh.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Optional mutation SPI. All handles and revisions originate in the host.
 * The host owns authorization, request claims and the lifetime of the execution session. */
public interface WorkspaceMutation extends WorkspaceExtension {
    enum Presence { VALUE, NULL, DEFAULT, MISSING }
    enum Semantics { ATOMIC, PER_ITEM, ASYNC }
    enum State { APPLIED, COMMITTED_READBACK_FAILED, ROLLED_BACK, REJECTED, PENDING, UNKNOWN }
    enum Path { SUBMIT, DIRECT }

    /** Lossless wire text, including decimal scale, zone, or provider-defined binary encoding.
     * Masked and incomplete values cannot enter a mutation. */
    record Value(String logicalType, String nativeType, String encoding, Presence presence, String text) {
        public Value {
            required(logicalType, nativeType, encoding);
            Objects.requireNonNull(presence);
            if ((presence == Presence.VALUE) != (text != null)) throw invalid();
        }
        @Override public String toString() { return "Value[" + presence + "]"; }
    }

    record Target(String tenant, String actor, String authorizationRevision, String connection,
                  String connectionRevision, String product, String handle, String generation,
                  String schemaRevision, Action action) {
        public Target {
            required(tenant, actor, authorizationRevision, connection, connectionRevision,
                    product, handle, generation, schemaRevision);
            if (!Set.of(Action.INSERT, Action.UPDATE, Action.DELETE, Action.PUBLISH, Action.OPERATE).contains(action))
                throw invalid();
        }
    }

    record Item(String handle, String version, Map<String,Value> expected, Map<String,Value> proposed) {
        public Item {
            required(handle, version);
            expected = Map.copyOf(expected);
            proposed = Map.copyOf(proposed);
            if (expected.values().stream().anyMatch(v -> v.presence() == Presence.DEFAULT)) throw invalid();
        }
    }

    /** Product constraints can only narrow the paths authorized by the host. */
    record Decision(Set<Path> paths, Set<String> reasons, Instant expiresAt) {
        public Decision {
            paths = Set.copyOf(paths);
            reasons = Set.copyOf(reasons);
            Objects.requireNonNull(expiresAt);
            if (paths.isEmpty() && reasons.isEmpty()) throw invalid();
        }
    }

    record Plan(String id, Target target, List<Item> items, Semantics semantics,
                String preview, Instant expiresAt) {
        public Plan {
            required(id, preview);
            Objects.requireNonNull(target);
            Objects.requireNonNull(semantics);
            Objects.requireNonNull(expiresAt);
            items = List.copyOf(items);
            if (items.isEmpty() || items.stream().map(Item::handle).distinct().count() != items.size())
                throw invalid();
        }
        @Override public String toString() { return "Plan[" + id + "]"; }
    }

    record Result(String handle, State state, Long affected, String code) {
        public Result {
            required(handle, code);
            if (handle.length()>128 || !code.matches("[A-Za-z0-9_.-]{1,80}")) throw invalid();
            Objects.requireNonNull(state);
            if (affected != null && (affected < 0 || state != State.APPLIED && state != State.COMMITTED_READBACK_FAILED)) throw invalid();
        }
    }

    record Receipt(String requestId, String planId, String executor, String nativeOperationId,
                   List<Result> results, Instant observedAt) {
        public Receipt {
            required(requestId, planId, executor);
            if (nativeOperationId!=null && nativeOperationId.length()>512) throw invalid();
            Objects.requireNonNull(observedAt);
            results = List.copyOf(results);
            if (results.isEmpty() || results.stream().map(Result::handle).distinct().count() != results.size())
                throw invalid();
        }
    }

    /** Pure planning and encoding. No client-supplied SQL or endpoints. */
    Value normalize(Value value);
    Decision assess(Target target, List<Item> items);
    Plan preview(String id, Target target, List<Item> items, Instant expiresAt);

    /** Host-resolved binding, never deserialized from a workspace request. */
    record Binding(Target target, NativeSnapshotProvider.Login login, String resource, String brokerCa,
                   MessageSourceProvider.Settings messageSettings) {
        public Binding(Target target, NativeSnapshotProvider.Login login, String resource, String brokerCa) {
            this(target,login,resource,brokerCa,null);
        }
        public Binding(Target target, NativeSnapshotProvider.Login login, String resource) {
            this(target,login,resource,null);
        }
        public Binding {
            Objects.requireNonNull(target);
            Objects.requireNonNull(login);
            Objects.requireNonNull(resource);
        }
        @Override public String toString() { return "Mutation binding"; }
    }

    /** Optional execution capability. Validation is side-effect free and precedes the durable claim. */
    interface Executor extends WorkspaceMutation {
        void validateBinding(Binding binding, Plan plan);
        Receipt dispatch(Binding binding, Plan plan, String requestId, String node) throws Exception;
    }

    /** Read-only snapshot for replacing a single scalar. Never take a version from the client. */
    interface MemberReplacement extends ScalarReplacement {}
    /** Explicit opt-in for key lifecycle changes, independent of existing value permissions. */
    interface KeyLifecycle extends MemberReplacement {}
    interface ScalarReplacement extends ResourceChange {}
    /** Explicit publication capability. Only the host may supply a resource binding. */
    /** Supports changing an existing inactive group position, separately from publication. */
    interface GroupOffset extends ResourceChange {}
    interface Publication extends ResourceChange {
        enum Selector { FIELD, SUBJECT, PARTITION }
        default Selector selector() { return usesSubject() ? Selector.SUBJECT : Selector.FIELD; }
        default boolean usesSourceSettings() { return false; }
        /** Compatibility for existing subject publishers. */
        default boolean usesSubject() { return false; }
    }
    interface ResourceChange extends Executor {
        String resourceHandle(String resource);
        Item capture(Binding binding, String original, String replacement) throws Exception;
    }

    /** Optional evidence lookup. Never resubmit the operation from a lookup. */
    interface Resolver {
        Receipt resolve(String requestId, Plan plan, String nativeOperationId) throws Exception;
    }

    private static void required(String... fields) {
        for (String field : fields) if (field == null || field.isBlank()) throw invalid();
    }
    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }
}
