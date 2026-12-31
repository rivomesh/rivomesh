package io.github.rivomesh.cdc.routing;

import java.util.HashSet;
import java.util.List;

/** Resolved inputs only. Discovery and physical naming are outside row evaluation. */
public record LogicalDataset(String id, List<SourceSelection> inputs, MergeMode merge,
                             Distribution distribution, RuleCompiler.Definition rule) {
    public enum MergeMode { NONE, UNION_ALL, KEYED_MERGE, CHANGELOG }
    public enum Distribution { SINGLE, SHARDED, NATIVE_PARTITION }

    public record SourceSelection(String sourceId, String database, String namespace, String table) {
        public SourceSelection {
            if (invalid(sourceId) || invalid(database) || invalid(table))
                throw new IllegalArgumentException("ROUTE_SOURCE_INVALID");
            if (namespace == null) namespace = "";
            if (!namespace.isEmpty() && invalid(namespace)) throw new IllegalArgumentException("ROUTE_NAMESPACE_INVALID");
        }
    }

    public LogicalDataset {
        if (invalid(id) || inputs == null || inputs.isEmpty() || merge == null || distribution == null)
            throw new IllegalArgumentException("ROUTE_DATASET_INVALID");
        inputs = List.copyOf(inputs);
        if (new HashSet<>(inputs).size() != inputs.size()) throw new IllegalArgumentException("ROUTE_INPUT_DUPLICATE");
        if (inputs.size() > 1 && merge == MergeMode.NONE) throw new IllegalArgumentException("ROUTE_MERGE_REQUIRED");
        if ((distribution == Distribution.SHARDED) != (rule != null))
            throw new IllegalArgumentException("ROUTE_DISTRIBUTION_INVALID");
    }

    static boolean invalid(String value) {
        return value == null || value.isBlank() || value.indexOf(0) >= 0;
    }
}
