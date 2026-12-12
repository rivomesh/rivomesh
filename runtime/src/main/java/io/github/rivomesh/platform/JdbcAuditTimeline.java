package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/** A rebuildable event-time index. The original audit rows and their chain remain authoritative. */
final class JdbcAuditTimeline {
    @FunctionalInterface
    interface Verifier {
        AuditStore.Event verify(ResultSet row, long sequence, String previous) throws Exception;
    }

    private final String events;
    private final String index;
    private final String cluster;

    JdbcAuditTimeline(String events, String index, String cluster) {
        this.events = events;
        this.index = index;
        this.cluster = cluster;
    }

    String schema() {
        String scope = cluster == null ? "" : "cluster_id VARCHAR(128) NOT NULL, ";
        String key = cluster == null ? "event_seq" : "cluster_id,event_seq";
        return "CREATE TABLE IF NOT EXISTS " + index + " (" + scope
                + "event_seq BIGINT NOT NULL, at_second BIGINT NOT NULL, at_nano INT NOT NULL, PRIMARY KEY (" + key + "),"
                + " FOREIGN KEY (" + key + ") REFERENCES " + events + " (" + key + ") ON DELETE CASCADE)";
    }

    long coveredThrough(Connection connection, long anchor) throws SQLException {
        String where = cluster == null ? "" : " WHERE cluster_id=?";
        try (var query = connection.prepareStatement("SELECT MAX(event_seq) FROM " + index + where)) {
            if (cluster != null) query.setString(1, cluster);
            try (var rows = query.executeQuery()) {
                rows.next();
                return Math.max(anchor, rows.getLong(1));
            }
        }
    }

    void add(Connection connection, List<AuditStore.Event> events) throws SQLException {
        if (events.isEmpty()) return;
        String values = cluster == null ? "(?,?,?)" : "(?,?,?,?)";
        try (var insert = connection.prepareStatement("INSERT INTO " + index + " VALUES " + values)) {
            for (var event : events) {
                var at = Instant.parse(event.at);
                int column = scope(insert);
                insert.setLong(column++, event.sequence);
                insert.setLong(column++, at.getEpochSecond());
                insert.setInt(column, at.getNano());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    List<AuditSearch.EventRow> read(Connection connection, long through, AuditSearch.Position before, int limit,
                                   boolean sqlExecutions, Verifier verifier) throws Exception {
        String scope = cluster == null ? "" : "cluster_id,";
        String join = cluster == null ? "" : " AND e.cluster_id=t.cluster_id";
        String restriction = cluster == null ? "" : " AND cluster_id=?";
        String boundary = before == null ? "" : " AND (at_second<? OR at_nano<? OR (at_nano=? AND event_seq<?))";
        // A completed SQL summary always contains elapsedMillis. The decoded event remains the final filter.
        String sqlFilter = sqlExecutions
                ? " AND EXISTS (SELECT 1 FROM " + events + " e WHERE e.event_seq=t0.event_seq"
                        + (cluster == null ? "" : " AND e.cluster_id=t0.cluster_id")
                        + " AND e.payload LIKE '%\"elapsedMillis\"%')"
                : "";
        // Page on the narrow time index before loading and authenticating each selected payload.
        String window = "SELECT " + scope + "event_seq,at_second,at_nano FROM " + index + " t0"
                + " WHERE event_seq<=? AND at_second<=?" + restriction + boundary + sqlFilter
                + " ORDER BY at_second DESC,at_nano DESC,event_seq DESC LIMIT ?";
        try (var query = connection.prepareStatement("SELECT e.*,t.at_second,t.at_nano FROM (" + window
                + ") t JOIN " + events + " e ON e.event_seq=t.event_seq" + join
                + " ORDER BY t.at_second DESC,t.at_nano DESC,t.event_seq DESC")) {
            query.setLong(1, through);
            query.setLong(2, before == null ? Instant.MAX.getEpochSecond() : before.at().getEpochSecond());
            int column = 3;
            if (cluster != null) query.setString(column++, cluster);
            if (before != null) {
                int nanos = before.at().getNano();
                query.setLong(column++, before.at().getEpochSecond());
                query.setInt(column++, nanos);
                query.setInt(column++, nanos);
                query.setLong(column++, before.sequence());
            }
            query.setInt(column, limit);
            var result = new ArrayList<AuditSearch.EventRow>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    long sequence = rows.getLong("event_seq");
                    String previous = rows.getString("previous_hash");
                    var event = verifier.verify(rows, sequence, previous);
                    var position = AuditSearch.Position.of(event);
                    if (position.at().getEpochSecond() != rows.getLong("at_second")
                            || position.at().getNano() != rows.getInt("at_nano"))
                        throw new IOException("AUDIT_TIME_INDEX_INVALID");
                    var data = Model.JSON.readValue(rows.getString("payload"),
                            new com.fasterxml.jackson.core.type.TypeReference<LinkedHashMap<String,Object>>() {});
                    data.put("previousHash", previous);
                    data.put("hash", rows.getString("event_hash"));
                    result.add(new AuditSearch.EventRow(position, data));
                }
            }
            return result;
        }
    }

    private int scope(PreparedStatement statement) throws SQLException {
        if (cluster == null) return 1;
        statement.setString(1, cluster);
        return 2;
    }

}
