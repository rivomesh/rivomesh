package io.github.rivomesh;

import io.github.rivomesh.cdc.PostgresTruncateProof;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.List;
import java.util.Map;

/** Compatibility contract for PostgreSQL source providers compiled against the V1 API. */
public interface PostgresCapture extends SourceAdapter {
    record HistoricalSlot(String database, String slot, String lsn, boolean failover, boolean matchingIdentity) {}

    @FunctionalInterface
    interface DiscoveryReview {
        void inspect(Connection connection, List<TableSchema> tables, String publication, HistoricalSlot slot) throws Exception;
    }

    List<TableSchema> discoverWithPermissions(DiscoveryReview permissions) throws Exception;
    Map<Integer, TableSchema> recordedTables();
    void approveTruncate(PostgresTruncateProof proof);
}
