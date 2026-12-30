package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.TaskScope;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Captures complete source commits with stable identities, including after reconnect or primary promotion.
 * Position comparisons and retention checks belong to the adapter for the same logical source.
 */
public interface SourceAdapter extends AutoCloseable {
    interface Receiver {
        /** Returns after the transaction and source position reach the host's required journal durability.
         * A source may acknowledge the original delivery after successful return. A thrown exception leaves it unacknowledged.
         */
        void committed(SourceTransaction transaction)throws Exception;
        /** Allow queued old-schema transactions to drain before the source reports a schema boundary. */
        default void awaitAcknowledged(SourcePosition position)throws Exception{}
        /** Notify before waiting for a blocked delivery callback when closing a stream. */
        default void cancelled(){}
    }
    interface Snapshot extends AutoCloseable {
        SourcePosition baseline();
        List<List<Cell>> next(int maximumRows)throws Exception;

        /** Rows already materialized at one captured position, with no open source resources. */
        static Snapshot materialized(SourcePosition position, List<List<Cell>> rows) {
            return new Snapshot() {
                private int index;
                @Override public SourcePosition baseline() { return position; }
                @Override public List<List<Cell>> next(int count) {
                    int start = index;
                    index = Math.min(rows.size(), start + count);
                    return rows.subList(start, index);
                }
                @Override public void close() {}
            };
        }

        /** An incremental source can establish a baseline without reading historical rows. */
        static Snapshot positionOnly(SourcePosition position) {
            return new Snapshot() {
                @Override public SourcePosition baseline() { return position; }
                @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
                @Override public void close() {}
            };
        }
    }
    interface Stream extends AutoCloseable {
        void check() throws Exception;

        /** For interruptible readers only. Every close waits, but only the first cancels delivery. */
        static void stopReader(AtomicBoolean closed, Receiver receiver, Thread thread,
                               long timeoutMillis, String timeoutCode) throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
                thread.interrupt();
            }
            thread.join(timeoutMillis);
            if (thread.isAlive()) throw new IllegalStateException(timeoutCode);
        }
    }
    /** One source-consistent view across tables; the write gate is bounded and explicitly released. */
    interface ConsistentRead extends AutoCloseable {
        SourcePosition baseline();
        Snapshot table(TableSchema table)throws Exception;
        void releaseWrites()throws Exception;
        void verify()throws Exception;
        @Override void close()throws Exception;
    }
    String type();
    /** Message sources expose a schema and starting position without snapshot rows. */
    default boolean hasRelationalSnapshot() { return true; }
    enum DraftReadAccess { PERMISSIONS, CHECK_RESOURCE, VERIFY_BEFORE_PROJECTION }

    default DraftReadAccess draftReadAccess() { return DraftReadAccess.PERMISSIONS; }

    record SnapshotStructure(String objectKind, String catalog) {}

    default SnapshotStructure projectedSnapshotStructure() {
        throw new UnsupportedOperationException("STRUCTURE_PROFILE_UNSUPPORTED");
    }

    List<TableSchema> discover()throws Exception;
    default List<TableSchema> discoverForPermissionReview(java.util.function.Supplier<JdbcPermissionReview> review)
            throws Exception { return discover(); }
    default List<TableSchema> discoverForPermissionReview(java.util.function.Supplier<JdbcPermissionReview> review,
                                                          boolean projectionOnly) throws Exception {
        return discoverForPermissionReview(review);
    }

    @FunctionalInterface
    interface SnapshotLookup { Journal.SnapshotState find(String scope, String tableId) throws Exception; }

    default List<TableSchema> discoverForReplay(List<TableSchema> history, SnapshotLookup snapshots) throws Exception {
        return discover();
    }

    /** Read-only check for source capabilities required after discovery. */
    default void checkReadAccess() throws Exception {}
    Snapshot snapshot(TableSchema table)throws Exception;
    Stream stream(SourcePosition captured,Receiver receiver)throws Exception;
    SourcePosition position()throws Exception;
    /** Proves a requested start against the position observed before discovering its schema. */
    default SourcePosition proveHistoricalStart(String requested, SourcePosition headBeforeDiscovery) throws Exception {
        throw new UnsupportedOperationException("SOURCE_HISTORICAL_START_UNSUPPORTED");
    }

    void validateFailover(SourcePosition captured,List<SourcePosition> snapshotDependencies)throws Exception;
    void checkTopology(SourcePosition captured,List<SourcePosition> snapshotDependencies)throws Exception;
    void requireSeparateDatabase(String driver,String url,String username,String password)throws Exception;

    /** Returns true after comparing physical identity on the opened journal connection. */
    default boolean verifySeparateJournalDatabase(java.sql.Connection connection, String driver, String url,
                                                  String username, String password) throws Exception {
        requireSeparateDatabase(driver, url, username, password);
        return false;
    }

    /** Returns true after a read-only physical identity check on the opened destination connection. */
    default boolean verifySeparateDestinationDatabase(java.sql.Connection connection, String driver, String url,
                                                       String username, String password) throws Exception {
        return verifySeparateJournalDatabase(connection, driver, url, username, password);
    }

    default boolean requiresSeparateDestination(TaskScope.Target target) { return false; }
    boolean includes(SourcePosition position,String transactionId);
    default boolean covers(SourcePosition captured,SourcePosition required){throw new UnsupportedOperationException("SOURCE_POSITION_COMPARISON_UNSUPPORTED");}
    default ConsistentRead consistentRead(List<TableSchema> tables,long maximumGateMillis,long maximumReadMillis)throws Exception{
        throw new UnsupportedOperationException("SOURCE_CONSISTENT_READ_UNSUPPORTED");
    }
    @Override void close()throws Exception;
}
