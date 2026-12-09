package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcHashPartitions.Layout;
import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcHashPartitions.Shards;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Native resize and verification inside the host's fenced destination transaction. */
public interface JdbcHashReshape {
    record Cut(String pipeline, String target, String table, String generation, String snapshot,
               long sequence, long epoch, String oldFingerprint, String newFingerprint) {}
    record Rows(int count, String sha256) {}
    record Evidence(String cut, List<String> beforeOids, List<String> afterOids, String layoutHash,
                    String parentObjects, Rows rows) {}

    interface Ownership {
        String legacyTable();
        String table();
        void initialize(Connection connection, String schema) throws SQLException;
        void claim(Connection connection, Relation leaf, Cut cut) throws SQLException;
        void lockAndVerify(Connection connection, Relation leaf, Cut cut) throws SQLException;
    }

    default JdbcStagedHashLayout staged() {
        throw new UnsupportedOperationException("HASH_SHARD_STAGED_RESHAPE_UNSUPPORTED");
    }

    boolean supports(Relation parent, Shards from, Shards to);
    void requireProfile(Connection connection, List<String> relations, long maximumRelationBytes) throws SQLException;
    Evidence reshape(Connection connection, ReceiptScope scope, Relation parent, Shards from, Shards to, Cut cut,
                     TableSchema table, Layout original, String parentObjects, Ownership ownership) throws Exception;
    Evidence recover(Connection connection, ReceiptScope scope, Relation parent, Cut cut, TableSchema table,
                     Layout layout, String parentObjects, Shards from, Shards to, Ownership ownership) throws Exception;
    String priorProof(Connection connection, Relation receipts, Cut cut, Layout layout) throws Exception;
    void clearPriorProof(Connection connection, Relation receipts, Cut cut, String previous) throws SQLException;
}
