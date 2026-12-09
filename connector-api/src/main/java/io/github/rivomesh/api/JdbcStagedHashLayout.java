package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native staged copy, progress receipts and partition publication during a fenced hash resize. */
public interface JdbcStagedHashLayout {
    record Stage(List<String> leaves, String schemaOid, String receiptsOid, String leafObjects) {}

    record Range(long last, long rows, long bytes, String sha256) {}

    record ProgressKey(Relation receipts, String pipeline, String target, String table) {}

    record RangeReceipt(int number, String evidence) {}

    @FunctionalInterface
    interface VerifyLeaf { void verify(Relation leaf) throws SQLException; }

    String guardUrl(String driver, String endpoint);

    Map<String, String> connectionOptions();

    void begin(Connection connection) throws SQLException;

    String progress(Connection connection, ProgressKey key) throws SQLException;

    void setProgress(Connection connection, ProgressKey key, String previous, String next) throws SQLException;

    boolean stageExists(Connection connection, String namespace) throws SQLException;

    Stage createStage(Connection connection, String namespace, Relation parent, String key, List<Relation> leaves)
            throws SQLException;

    Stage stageIdentity(Connection connection, String namespace, List<Relation> leaves) throws SQLException;

    void dropStage(Connection connection, String namespace, List<Relation> leaves) throws SQLException;

    List<RangeReceipt> ranges(Connection connection, String namespace, int limit) throws SQLException;

    void appendRange(Connection connection, String namespace, int index, String evidence) throws SQLException;

    void copy(Connection connection, Relation parent, String key, List<String> columns, List<Relation> leaves,
              Long after, long last) throws SQLException;

    Range observeRange(Connection connection, List<Relation> source, String key, Long after, Long last,
                       int maxRows, long maxBytes, long maxRowBytes) throws SQLException;

    boolean hasRowsAfter(Connection connection, List<Relation> source, String key, Long after) throws SQLException;

    void publish(Connection connection, String namespace, Relation parent, List<Relation> previous,
                 List<Relation> staged, List<Relation> next, VerifyLeaf verify) throws SQLException;
}
