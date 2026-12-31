package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.TreeSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Explicit bindings only. No row value is ever interpolated into an identifier or file path. */
public final class TargetLayout {
    public enum Kind { TABLE, FILE_PARTITION }

    /** physicalId is the resolved storage identity, shared by aliases of one destination. */
    public record Scope(String physicalId, Kind kind, int identifierBytes, Set<String> reservedNamespaces,
                        Set<String> reservedObjects) {
        public Scope {
            if (LogicalDataset.invalid(physicalId) || kind == null || identifierBytes < 1)
                throw new IllegalArgumentException("ROUTE_SCOPE_INVALID");
            reservedNamespaces = Collections.unmodifiableSet(new TreeSet<>(reservedNamespaces));
            reservedObjects = Collections.unmodifiableSet(new TreeSet<>(reservedObjects));
        }

        private String identifier(String name) {
            if (LogicalDataset.invalid(name) || !StandardCharsets.UTF_8.newEncoder().canEncode(name)
                    || name.getBytes(StandardCharsets.UTF_8).length > identifierBytes)
                throw new IllegalArgumentException("TARGET_IDENTIFIER_INVALID");
            if (kind == Kind.FILE_PARTITION) {
                if (name.equals(".") || name.equals("..") || name.contains("/") || name.contains("\\"))
                    throw new IllegalArgumentException("ROUTE_PATH_INVALID");
                return name;
            }
            return name.toLowerCase(Locale.ROOT);
        }

        private List<String> ownershipKey(Location target) {
            String database = target.database.isEmpty() ? "" : identifier(target.database);
            String namespace = target.namespace.isEmpty() ? "" : identifier(target.namespace);
            String object = identifier(target.object);
            if (reservedNamespaces.stream().anyMatch(namespace::equalsIgnoreCase)
                    || reservedObjects.stream().anyMatch(object::equalsIgnoreCase)
                    || kind == Kind.TABLE && TargetOwnership.reserved(object))
                throw new IllegalArgumentException("TABLE_ROUTE_DESTINATION_RESERVED");
            if (kind == Kind.TABLE && !target.partition.isEmpty())
                throw new IllegalArgumentException("ROUTE_TABLE_PARTITION_INVALID");
            String partition = target.partition.isEmpty() ? "" : identifier(target.partition);
            return List.of(physicalId, database, namespace, object, partition);
        }
    }

    public record Location(String targetId, String database, String namespace, String object, String partition) {
        public Location {
            if (LogicalDataset.invalid(targetId) || LogicalDataset.invalid(object))
                throw new IllegalArgumentException("ROUTE_LOCATION_INVALID");
            if (database == null) database = "";
            if (namespace == null) namespace = "";
            if (partition == null) partition = "";
        }
    }

    public record Binding(List<String> path, Location location) {
        public Binding {
            if (path == null || path.stream().anyMatch(LogicalDataset::invalid) || location == null)
                throw new IllegalArgumentException("ROUTE_BINDING_INVALID");
            path = List.copyOf(path);
        }
    }

    private final Map<List<String>, Location> locations;

    TargetLayout(List<Binding> bindings, Map<String, Scope> scopes, Set<List<String>> expected) {
        var assigned = new HashMap<List<String>, Location>();
        var occupied = new HashSet<List<String>>();
        for (var binding : bindings) {
            var location = binding.location;
            var scope = scopes.get(location.targetId);
            if (scope == null) throw new IllegalArgumentException("ROUTE_TARGET_UNKNOWN");
            if (assigned.putIfAbsent(binding.path, location) != null)
                throw new IllegalArgumentException("ROUTE_BINDING_DUPLICATE");
            if (!occupied.add(scope.ownershipKey(location)))
                throw new IllegalArgumentException("TABLE_ROUTE_COLLISION");
        }
        if (!expected.equals(assigned.keySet())) throw new IllegalArgumentException("ROUTE_LAYOUT_INCOMPLETE");
        locations = Map.copyOf(assigned);
    }

    public Location resolve(List<String> path) {
        Location result = locations.get(path);
        if (result == null) throw new IllegalArgumentException("ROUTE_PATH_UNBOUND");
        return result;
    }
}
