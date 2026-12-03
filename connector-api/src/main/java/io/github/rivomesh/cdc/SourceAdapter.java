package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.util.*;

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
    }
    interface Stream extends AutoCloseable { void check()throws Exception; }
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
    List<TableSchema> discover()throws Exception;
    Snapshot snapshot(TableSchema table)throws Exception;
    Stream stream(SourcePosition captured,Receiver receiver)throws Exception;
    SourcePosition position()throws Exception;
    void validateFailover(SourcePosition captured,List<SourcePosition> snapshotDependencies)throws Exception;
    void checkTopology(SourcePosition captured,List<SourcePosition> snapshotDependencies)throws Exception;
    void requireSeparateDatabase(String driver,String url,String username,String password)throws Exception;
    boolean includes(SourcePosition position,String transactionId);
    default boolean covers(SourcePosition captured,SourcePosition required){throw new UnsupportedOperationException("SOURCE_POSITION_COMPARISON_UNSUPPORTED");}
    default ConsistentRead consistentRead(List<TableSchema> tables,long maximumGateMillis,long maximumReadMillis)throws Exception{
        throw new UnsupportedOperationException("SOURCE_CONSISTENT_READ_UNSUPPORTED");
    }
    @Override void close()throws Exception;
}
