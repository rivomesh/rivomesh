package io.github.rivomesh;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** A dedicated session for the Huawei SQL logical slot protocol. */
public final class GaussDbCdcSlot {
    public static final int DEFAULT_CAPTURE_QUERY_TIMEOUT_SECONDS = 15;
    private static final int SLOT_CONTROL_TIMEOUT_SECONDS = 15;
    static final String READ_INTERRUPTED = "GAUSSDB_CDC_SLOT_READ_INTERRUPTED";
    static final String ACK_INTERRUPTED = "GAUSSDB_CDC_SLOT_ACK_INTERRUPTED";
    private static final int MAX_PEEK_CHARS = 32 * 1024 * 1024;
    private static final String INSPECT = """
            SELECT plugin,slot_type,datoid::text,active,restart_lsn,confirmed_flush,confirmed_csn::text,remote_stream
            FROM pg_catalog.pg_get_replication_slots() WHERE slot_name=?
            """;
    private static final String INSPECT_CENTRALIZED_B = """
            SELECT plugin,slot_type,datoid::text,active,restart_lsn,confirmed_flush,confirmed_csn::text,dummy_standby
            FROM pg_catalog.pg_get_replication_slots() WHERE slot_name=?
            """;
    private static final String PEEK = """
            SELECT location,xid::text,data
            FROM pg_catalog.pg_logical_slot_peek_changes(?,NULL,1,'decode-style','j',
                    'include-xids','true','skip-empty-xacts','on','enable-ddl-decoding','true')
            """;
    private static final String PEEK_SELECTED = """
            SELECT location,xid::text,%s
            FROM pg_catalog.pg_logical_slot_peek_changes(CAST(? AS name),NULL,1,'decode-style','j',
                    'include-xids','true','include-timestamp','false','skip-empty-xacts','true',
                    'enable-ddl-decoding','true','enable-ddl-json-format','false','white-table-list',CAST(? AS text))
            """;
    // The centralized B SQL function picks the frame format itself and rejects explicit j or t.
    private static final String PEEK_CENTRALIZED_B = """
            SELECT location,xid::text,data
            FROM pg_catalog.pg_logical_slot_peek_changes(CAST(? AS name),NULL,1,
                    'include-xids','true','include-timestamp','false','skip-empty-xacts','true',
                    'enable-ddl-decoding','true','white-table-list',CAST(? AS text))
            """;
    private static final String PEEK_ROWS_TO_DDL = """
            SELECT location,xid::text,%s
            FROM pg_catalog.pg_logical_slot_peek_changes(CAST(? AS name),?,?,
                    'include-xids','true','include-timestamp','false','skip-empty-xacts','false',
                    'enable-ddl-decoding','false',%s'white-table-list',CAST(? AS text))
            """;
    private static final String ADVANCE = "SELECT * FROM pg_catalog.pg_replication_slot_advance(CAST(? AS name),CAST(? AS text))";

    private final Connection db;
    private final String slot;
    private final String databaseOid;
    private final String selectedRelations;
    private final boolean nativeText;
    private final boolean sqlAscii;
    private final int queryTimeoutSeconds;

    GaussDbCdcSlot(Connection db, String slot, String databaseOid) {
        this(db, slot, databaseOid, null);
    }

    // The B-mode profile uses the catalog layout observed on 505.2.1.SPC0800.
    GaussDbCdcSlot(Connection db, String slot, String databaseOid, String selectedRelations) {
        this(db, slot, databaseOid, selectedRelations, false);
    }

    GaussDbCdcSlot(Connection db, String slot, String databaseOid, String selectedRelations, boolean nativeText) {
        this(db, slot, databaseOid, selectedRelations, nativeText, false);
    }

    GaussDbCdcSlot(Connection db, String slot, String databaseOid, String selectedRelations, boolean nativeText,
                   boolean sqlAscii) {
        this(db, slot, databaseOid, selectedRelations, nativeText, sqlAscii,
                DEFAULT_CAPTURE_QUERY_TIMEOUT_SECONDS);
    }

    GaussDbCdcSlot(Connection db, String slot, String databaseOid, String selectedRelations, boolean nativeText,
                   boolean sqlAscii, int queryTimeoutSeconds) {
        this.db = db;
        this.slot = slot;
        this.databaseOid = databaseOid;
        this.selectedRelations = selectedRelations;
        this.nativeText = nativeText;
        this.sqlAscii = sqlAscii;
        this.queryTimeoutSeconds = queryTimeoutSeconds;
    }

    /** Coordinates RivoMesh consumers. An administrator must keep this slot exclusive to the task. */
    long claim() throws SQLException {
        GaussDbCnSlots.claimTaskLock(db, slot);
        return confirmed();
    }

    long confirmed() throws SQLException {
        return inspectConfirmed(false);
    }

    long inspectConfirmed(boolean live) throws SQLException {
        try (var query = prepare(selectedRelations == null ? INSPECT : INSPECT_CENTRALIZED_B,
                SLOT_CONTROL_TIMEOUT_SECONDS)) {
            query.setString(1, slot);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid("GAUSSDB_CDC_SLOT_MISSING");
                requireProfile(row, live);
                long restart = lsn(row.getString(5)), confirmed = lsn(row.getString(6));
                if (Long.compareUnsigned(restart, confirmed) > 0)
                    throw invalid("GAUSSDB_CDC_SLOT_RETAINED_RANGE_INVALID");
                if (row.next()) throw invalid("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH");
                return confirmed;
            }
        }
    }

    private void requireProfile(ResultSet row, boolean live) throws SQLException {
        String csn = row.getString(7);
        // The final flag is remote_stream or dummy_standby depending on the catalog layout.
        boolean nonLocalSlot = row.getBoolean(8);
        boolean missingLocality = row.wasNull();
        if (!"mppdb_decoding".equals(row.getString(1)) || !"logical".equals(row.getString(2))
                || !databaseOid.equals(row.getString(3)) || nonLocalSlot || missingLocality)
            throw invalid("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH");
        if (csn != null && !csn.equals("0"))
            throw invalid("GAUSSDB_CDC_SLOT_REQUIRES_LSN");
        if (row.getBoolean(4) && !live) throw new java.sql.SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE", "55P03");
        if (row.wasNull()) throw invalid("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH");
    }

    /** The count includes BEGIN and COMMIT, and Huawei finishes the last transaction before returning. */
    List<GaussDbSqlDecoding.Frame> peek(int maximumRows) throws SQLException {
        String selectedData = sqlAscii ? PostgresFamilySql.validateSqlAsciiUtf8("data") : "data";
        String sql = nativeText ? PEEK_CENTRALIZED_B : selectedRelations == null ? PEEK
                : PEEK_SELECTED.formatted(selectedData);
        return peek(sql,maximumRows, null);
    }

    /**
     * Verify the same retained commit again with DDL output disabled. Empty transaction markers
     * distinguish a confirmed empty projection from a peek which never reached the commit.
     */
    boolean noSelectedRowsAtDdl(long confirmed, GaussDbSqlDecoding.DdlCommit boundary, int maximumRows) throws Exception {
        if (selectedRelations == null) return false;
        String data = !nativeText && sqlAscii ? PostgresFamilySql.validateSqlAsciiUtf8("data") : "data";
        String options = nativeText ? "" : "'decode-style','j',";
        var frames = peek(PEEK_ROWS_TO_DDL.formatted(data,options),maximumRows,PostgresSourcePosition.format(boundary.lsn()),
                GaussDbLogicalDdl.includeRenameTargets(selectedRelations,boundary));
        if (frames.isEmpty()) return false;
        var last = frames.getLast();
        if (!boundary.xid().equals(last.xid()) || lsn(last.location()) != boundary.lsn()) return false;
        boolean[] selectedRows = {false};
        long observed = GaussDbSqlDecoding.apply(frames,confirmed,confirmed,maximumRows,nativeText,
                transaction -> selectedRows[0] |= !transaction.changes().isEmpty(), position -> position);
        return observed == boundary.lsn() && !selectedRows[0] && confirmed() == confirmed;
    }

    private List<GaussDbSqlDecoding.Frame> peek(String sql, int maximumRows, String stopLsn) throws SQLException {
        return peek(sql,maximumRows,stopLsn,selectedRelations);
    }

    private List<GaussDbSqlDecoding.Frame> peek(String sql, int maximumRows, String stopLsn, String relations) throws SQLException {
        var frames = new ArrayList<GaussDbSqlDecoding.Frame>();
        db.setAutoCommit(false);
        try {
            if (selectedRelations != null) {
                try (var session = db.createStatement()) {
                    PostgresFamilySql.configureSnapshot(session);
                }
            }
            try (var query = prepare(sql, queryTimeoutSeconds)) {
                query.setString(1, slot);
                if (stopLsn != null) {
                    query.setString(2,stopLsn);
                    query.setInt(3,Math.addExact(maximumRows,2));
                    query.setString(4,relations);
                } else if (relations != null) query.setString(2, relations);
                query.setFetchSize(1);
                try (var rows = query.executeQuery()) {
                    int chars = 0;
                    while (rows.next()) {
                        String data = rows.getString(3);
                        if (data == null || data.length() > MAX_PEEK_CHARS - chars || frames.size() >= maximumRows + 2)
                            throw invalid("GAUSSDB_CDC_TRANSACTION_TOO_LARGE");
                        frames.add(new GaussDbSqlDecoding.Frame(rows.getString(1), rows.getString(2), data));
                        chars += data.length();
                    }
                } catch (SQLException failure) {
                    if ("57014".equals(failure.getSQLState()))
                        throw new QueryInterrupted(READ_INTERRUPTED, queryTimeoutSeconds, failure);
                    throw failure;
                }
            }
        } finally {
            db.rollback();
            db.setAutoCommit(true);
        }
        if (!frames.isEmpty() && !GaussDbSqlDecoding.isCommit(frames.getLast().data()))
            throw invalid("GAUSSDB_CDC_PEEK_INCOMPLETE");
        return frames;
    }

    long advance(long expected, long durable) throws SQLException {
        if (Long.compareUnsigned(durable, expected) <= 0 || confirmed() != expected)
            throw invalid("GAUSSDB_CDC_SLOT_CHANGED_BEFORE_ACK");
        try (var query = prepare(ADVANCE, queryTimeoutSeconds)) {
            query.setString(1, slot);
            query.setString(2, PostgresSourcePosition.format(durable));
            try (var row = query.executeQuery()) {
                if (!row.next() || !slot.equals(row.getString(1)) || lsn(row.getString(2)) != durable || row.next())
                    throw invalid("GAUSSDB_CDC_SLOT_ADVANCE_UNVERIFIED");
            }
        } catch (SQLException failure) {
            if ("57014".equals(failure.getSQLState()))
                throw new QueryInterrupted(ACK_INTERRUPTED, queryTimeoutSeconds, failure);
            throw failure;
        }
        return confirmed();
    }

    private PreparedStatement prepare(String sql, int timeoutSeconds) throws SQLException {
        var query = db.prepareStatement(sql);
        try {
            query.setQueryTimeout(timeoutSeconds);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static final class QueryInterrupted extends SQLException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "gaussSlotQueryTimeoutSeconds"; }
        @Override public Object contextValue() { return timeoutSeconds; }
        @Override public String failureCode() { return getMessage(); }

        final int timeoutSeconds;

        QueryInterrupted(String code, int timeoutSeconds, SQLException failure) {
            super(code, failure.getSQLState(), failure.getErrorCode(), failure);
            this.timeoutSeconds = timeoutSeconds;
        }
    }

    private static long lsn(String value) {
        try {
            long lsn = PostgresSourcePosition.parse(value);
            if (lsn != 0) return lsn;
        } catch (IllegalArgumentException ignored) {
            // The driver value is never included in diagnostics.
        }
        throw invalid("GAUSSDB_CDC_SLOT_POSITION_UNAVAILABLE");
    }

    private static IllegalStateException invalid(String code) {
        return new IllegalStateException(code);
    }
}
