package io.github.rivomesh.api;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Product-specific read-only grant observations for a scoped transactional writer. */
@FunctionalInterface
public interface JdbcWritePermissions {
    String KEYLESS_IDENTITY_COLUMN = "_rivomesh_row_id";

    record Relation(String namespace, String table, List<String> columns, boolean keyless) {
        public Relation(String namespace, String table, List<String> columns) { this(namespace, table, columns, false); }
    }
    record Destination(String target, String metadata, TaskScope.Mode mode, Iterable<Relation> relations,
                       Set<String> namespaces) {
        public Destination(String target, String metadata, TaskScope.Mode mode, Iterable<Relation> relations) {
            this(target, metadata, mode, relations, relationNamespaces(relations));
        }

        private static Set<String> relationNamespaces(Iterable<Relation> relations) {
            var namespaces = new java.util.LinkedHashSet<String>();
            for (var relation : relations) namespaces.add(relation.namespace());
            return namespaces;
        }
    }
    record ReceiptScope(String suffix, List<String> select, List<String> insert, Set<String> update) {}
    record ColumnAccess(List<String> select, List<String> insert, Set<String> update) {}

    void inspect(Connection connection, Destination destination, JdbcPermissionReview review);

    interface Provider {
        JdbcWritePermissions writePermissions(String product);
    }

    // Current checkpoint, snapshot and ownership SQL used by JdbcSink and TargetOwnership.
    ReceiptScope JOB_RECEIPT = new ReceiptScope("job",
            List.of("pipeline_id", "subscription_id", "fingerprint", "generation", "epoch", "stream_seq", "transaction_id", "transaction_hash"),
            List.of("pipeline_id", "subscription_id", "fingerprint", "generation", "epoch", "stream_seq"),
            Set.of("epoch", "stream_seq", "transaction_id", "transaction_hash"));
    ReceiptScope TABLE_RECEIPT = new ReceiptScope("table",
            List.of("pipeline_id", "subscription_id", "table_id", "schema_version", "schema_hash", "snapshot_id", "snapshot_state",
                    "next_part", "row_count", "last_part_hash"),
            List.of("pipeline_id", "subscription_id", "table_id", "schema_version", "schema_hash", "next_part", "row_count"),
            Set.of("snapshot_id", "snapshot_state", "next_part", "row_count", "last_part_hash"));
    List<String> OWNERSHIP_COLUMNS = List.of("table_name", "pipeline_id", "subscription_id", "generation");
    ReceiptScope OWNER_RECEIPT = new ReceiptScope(null, OWNERSHIP_COLUMNS, OWNERSHIP_COLUMNS, Set.of());

    static ColumnAccess receiptAccess(ReceiptScope receipt, Set<String> columns, TaskScope.Mode mode,
                                              boolean includeRecoveryColumns) {
        var select = new ArrayList<>(receipt.select());
        var insert = new ArrayList<>(receipt.insert());
        var update = new HashSet<>(receipt.update());
        if (includeRecoveryColumns && receipt == JOB_RECEIPT && (columns.contains("skip_operation") || columns.contains("skip_hash"))) {
            select.addAll(List.of("skip_operation", "skip_hash"));
            update.addAll(List.of("skip_operation", "skip_hash"));
        }
        if (receipt == JOB_RECEIPT && mode == TaskScope.Mode.SNAPSHOT_ONLY) update.retainAll(Set.of("epoch"));
        if (receipt == TABLE_RECEIPT && mode == TaskScope.Mode.INCREMENTAL_ONLY) {
            select.remove("last_part_hash");
            insert.addAll(List.of("snapshot_id", "snapshot_state", "last_part_hash"));
            update.clear();
        }
        return new ColumnAccess(select, insert, update);
    }

}
