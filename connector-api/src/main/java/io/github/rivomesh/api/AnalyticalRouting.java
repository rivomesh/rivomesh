package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;

import java.util.Collection;
import java.util.Map;
import java.util.Set;

/** A host-resolved analytical table route. Providers do not need the task configuration model. */
public interface AnalyticalRouting {
    interface Destination {
        String namespace();
        String table();
    }

    record TableDestination(String namespace, String table) implements Destination {}

    Destination resolve(TableSchema table);
    Collection<String> namespaces();
    default boolean includes(TableSchema table) { return resolve(table) != null; }

    static AnalyticalRouting mapped(Map<String,String> mappings) {
        Map<String,String> destinations = Map.copyOf(mappings);
        Set<String> namespaces = Set.copyOf(destinations.values());
        return new AnalyticalRouting() {
            @Override public Destination resolve(TableSchema table) {
                String namespace = destinations.get(table.database);
                return namespace == null ? null : new TableDestination(namespace, table.name);
            }

            @Override public Collection<String> namespaces() { return namespaces; }
        };
    }
}
