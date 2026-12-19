package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceExtension.Descriptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;

/** Immutable node-local snapshot. Descriptors are never themselves authority to perform an action. */
final class WorkspaceExtensions {
    private static class Local {
        static final WorkspaceExtensions INSTANCE = discover(WorkspaceExtensions.class.getClassLoader());
    }

    static WorkspaceExtensions local() { return Local.INSTANCE; }

    record Key(String product, String capability) {}
    record Entry(Descriptor descriptor, String source, String failure, WorkspaceExtension implementation) {}
    record Scope(Set<Action> node, Set<Action> tenant, Set<Action> connection, Set<Action> resource,
                 Set<Action> identity, Set<Action> object, Set<Action> product) {
        Scope {
            node = Set.copyOf(node);
            tenant = Set.copyOf(tenant);
            connection = Set.copyOf(connection);
            resource = Set.copyOf(resource);
            identity = Set.copyOf(identity);
            object = Set.copyOf(object);
            product = Set.copyOf(product);
        }
    }
    enum Denial { UNAVAILABLE, VERSION, UNDECLARED, NODE, TENANT, CONNECTION, RESOURCE, IDENTITY, OBJECT, PRODUCT }
    record Decision(Action action, Denial denial) {
        boolean allowed() { return denial == null; }
    }

    private final Map<Key, Entry> entries;
    private final List<String> errors;

    private WorkspaceExtensions(Map<Key, Entry> entries, List<String> errors) {
        this.entries = Map.copyOf(entries);
        this.errors = List.copyOf(errors);
    }

    static WorkspaceExtensions discover(ClassLoader loader) {
        return index(ServiceLoader.load(WorkspaceExtension.class, loader));
    }

    static WorkspaceExtensions index(Iterable<WorkspaceExtension> extensions) {
        var entries = new HashMap<Key, Entry>();
        var errors = new ArrayList<String>();
        var iterator = extensions.iterator();
        while (true) {
            try {
                if (!iterator.hasNext()) break;
                var extension = iterator.next();
                var d = extension.descriptor();
                var key = new Key(d.product(), d.capability());
                String failure;
                if (entries.containsKey(key)) failure = "DUPLICATE";
                else if (d.version() != 1) failure = "VERSION";
                else if (!compatible(extension, d)) failure = "IMPLEMENTATION";
                else {
                    try { failure = extension.installed() ? null : "DEPENDENCY"; }
                    catch (RuntimeException | LinkageError unavailable) { failure = "DEPENDENCY"; }
                }
                var source = extension.getClass().getName();
                if (entries.containsKey(key)) source = entries.get(key).source() + ", " + source;
                entries.put(key, new Entry(d, source, failure, failure == null ? extension : null));
                if (failure != null) errors.add(key + " " + source + " " + failure);
            } catch (ServiceConfigurationError | LinkageError | RuntimeException invalid) {
                errors.add("INVALID_PROVIDER " + invalid.getClass().getSimpleName());
            }
        }
        return new WorkspaceExtensions(entries, errors);
    }

    private static boolean compatible(WorkspaceExtension extension, Descriptor d) {
        return switch (d.capability()) {
            case "result.origin" -> extension instanceof WorkspaceExtension.Lineage
                    && d.actions().equals(Set.of(Action.QUERY));
            case "change.plan" -> extension instanceof WorkspaceExtension.Planner
                    && Set.of(Action.INSERT, Action.UPDATE, Action.DELETE).containsAll(d.actions());
            default -> extension instanceof WorkspaceExtension.Browser
                    && d.actions().equals(Set.of(Action.BROWSE));
        };
    }

    record Availability(Descriptor declared, List<Decision> actions) {}

    List<Availability> available(String product, Scope scope) {
        return entries.entrySet().stream()
                .filter(e -> e.getKey().product().equals(product))
                .sorted(java.util.Comparator.comparing(e -> e.getKey().capability()))
                .map(e -> {
                    var d = e.getValue().descriptor();
                    return new Availability(d, d.actions().stream().sorted()
                            .map(action -> decide(e.getKey(), 1, action, scope)).toList());
                }).toList();
    }

    WorkspaceExtension.Planner planner(String product) {
        var entry = entries.get(new Key(product, "change.plan"));
        return entry != null && entry.implementation() instanceof WorkspaceExtension.Planner planner ? planner : null;
    }

    WorkspaceExtension.Lineage lineage(String product) {
        var entry = entries.get(new Key(product, "result.origin"));
        return entry != null && entry.implementation() instanceof WorkspaceExtension.Lineage lineage ? lineage : null;
    }

    Collection<Entry> inventory() { return entries.values(); }
    List<String> errors() { return errors; }

    // Until a result has a verified mapping, never advertise row editing.
    List<Decision> editing(String product, boolean maySubmit, Set<Action> verifiedColumns) {
        var key = new Key(product, "change.plan");
        if (!entries.containsKey(key)) return List.of();
        var changes = Set.of(Action.INSERT, Action.UPDATE, Action.DELETE);
        var scope = new Scope(changes, changes, changes, maySubmit ? changes : Set.of(),
                changes, verifiedColumns, changes);
        return changes.stream().sorted().map(action -> decide(key, 1, action, scope)).toList();
    }

    Decision decide(Key key, int version, Action action, Scope scope) {
        var entry = entries.get(key);
        if (entry == null || entry.failure() != null) return new Decision(action, Denial.UNAVAILABLE);
        if (entry.descriptor().version() != version) return new Decision(action, Denial.VERSION);
        if (!entry.descriptor().actions().contains(action)) return new Decision(action, Denial.UNDECLARED);
        if (!scope.node().contains(action)) return new Decision(action, Denial.NODE);
        if (!scope.tenant().contains(action)) return new Decision(action, Denial.TENANT);
        if (!scope.connection().contains(action)) return new Decision(action, Denial.CONNECTION);
        if (!scope.resource().contains(action)) return new Decision(action, Denial.RESOURCE);
        if (!scope.identity().contains(action)) return new Decision(action, Denial.IDENTITY);
        if (!scope.object().contains(action)) return new Decision(action, Denial.OBJECT);
        if (!scope.product().contains(action)) return new Decision(action, Denial.PRODUCT);
        return new Decision(action, null);
    }
}
