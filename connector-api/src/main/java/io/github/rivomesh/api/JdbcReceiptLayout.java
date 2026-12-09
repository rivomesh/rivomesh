package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/** Physical receipt ownership and object moves within a host-controlled, fenced transaction. */
public interface JdbcReceiptLayout {
    /** Stable names of the tables that participate in the forward and reverse migration. */
    record Names(String legacyReceiptPrefix, String currentReceiptPrefix, Set<String> receiptSuffixes,
                 String jobSuffix, String writerHandoffSuffix, String legacyOwnership, String currentOwnership) {
        public Names {
            receiptSuffixes = Set.copyOf(receiptSuffixes);
        }

        public Relation job(String schema, String prefix) {
            return new Relation(schema, prefix + jobSuffix);
        }

        public Relation writerHandoff(String schema, String prefix) {
            return new Relation(schema, prefix + writerHandoffSuffix);
        }
    }

    record ObjectId(long oid, String name) {}

    record SubscriptionReceipt(String pipelineId, String subscriptionId, String fingerprint, String generation,
                               Long epoch, Long sequence, String serialized) {}

    record OwnershipReceipt(String pipelineId, String subscriptionId, String generation, String serialized) {}

    default Names names() {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    /** Uses the same qualified representation as owners, lock and rows. */
    default String relationName(Relation relation) {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void renameOwnership(Connection connection, Relation owner, long oid, String renamed) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void requireCurrentLayout(Connection connection, String schema) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void requireReleasedWriter(Connection connection, String schema) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void requireNoWriterHandoff(Connection connection, Relation handoff) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void subscriptions(Connection connection, Relation job, Consumer<SubscriptionReceipt> consume) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default SubscriptionReceipt subscription(Connection connection, Relation job, String pipeline, String target) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    default void ownershipRows(Connection connection, Relation owner, Consumer<OwnershipReceipt> consume) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    void configure(Connection connection) throws SQLException;
    boolean lockDatabase(Connection connection, long challenge) throws SQLException;
    List<ObjectId> objects(Connection connection, String schema, String prefix, String other, Set<String> suffixes)
            throws SQLException;
    long ownership(Connection connection, String schema, String expected, String conflicting) throws SQLException;
    Set<String> owners(Connection connection, Collection<String> schemas, String legacy, String current)
            throws SQLException;
    void lock(Connection connection, Collection<String> relations) throws SQLException;
    void rename(Connection connection, Relation relation, long oid, String from, String to, String renamed,
                String aliasToExclude) throws SQLException;
    String rowJson(String alias);
    void rows(Connection connection, String relation, Consumer<String> consume) throws SQLException;
}
