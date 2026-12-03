package io.github.rivomesh;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

/** Transaction framing for Huawei's centralized mppdb_decoding SQL peek on an LSN-based slot. */
final class GaussDbSqlDecoding {
    private static final String XID = "([1-9][0-9]{0,19})";
    private static final Pattern BEGIN = Pattern.compile("BEGIN (?:XID: )?" + XID + "[ \t]*",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern COMMIT = Pattern.compile("COMMIT (?:XID: )?" + XID
            + "(?: \\(at [^()\\r\\n]{1,100}\\))?(?: CSN " + XID + ")?[ \t]*", Pattern.CASE_INSENSITIVE);
    private static final Pattern LSN = Pattern.compile("[0-9a-fA-F]{1,8}/[0-9a-fA-F]{1,8}");
    private static final int MAX_FRAME_CHARS = 4 * 1024 * 1024;
    private static final int MAX_TRANSACTION_CHARS = 32 * 1024 * 1024;

    record Frame(String location, String xid, String data) {}
    record Column(String name, String type, String value) {}
    record Change(String relation, String operation, List<Column> columns, List<Column> oldKeys) {}
    record Transaction(String xid, long commitLsn, List<Change> changes) {}

    record DdlCommit(String xid, long lsn, List<Frame> frames, boolean mixed) {
        String digest() { return Codec.sha256(Codec.encode(this)); }
    }

    static final class DdlBlocked extends IOException {
        private final DdlCommit commit;

        DdlBlocked(DdlCommit commit) {
            super("GAUSSDB_DDL_REQUIRES_PLAN");
            this.commit = commit;
        }

        DdlCommit commit() { return commit; }
    }

    @FunctionalInterface
    interface Persist {
        /** Returns after the transaction and its commit position are durable together. */
        void transaction(Transaction committed) throws Exception;
    }

    @FunctionalInterface
    interface Advance {
        /** Advances the dedicated slot and returns its observed confirmed_flush. */
        long to(long commitLsn) throws Exception;
    }

    @FunctionalInterface
    interface DdlScope {
        boolean outsideCaptureScope(long slotCheckpoint, DdlCommit commit) throws Exception;
    }

    private GaussDbSqlDecoding() {}

    static boolean isCommit(String data) { return COMMIT.matcher(data).matches(); }

    /**
     * Applies one non-consuming peek. The caller must verify slot identity and exclusively own it
     * throughout the operation. A trailing uncommitted transaction remains available on the next peek.
     */
    static long apply(Iterable<Frame> frames, long confirmed, long durable, int maxChanges,
                      Persist persist, Advance advance) throws Exception {
        return apply(frames, confirmed, durable, maxChanges, false, persist, advance);
    }

    static long apply(Iterable<Frame> frames, long confirmed, long durable, int maxChanges,
                      boolean sqlLiterals, Persist persist, Advance advance) throws Exception {
        return apply(frames, confirmed, durable, maxChanges, sqlLiterals, null, persist, advance);
    }

    static long apply(Iterable<Frame> frames, long confirmed, long durable, int maxChanges, boolean sqlLiterals,
                      String approvedDdl, Persist persist, Advance advance) throws Exception {
        return apply(frames, confirmed, durable, maxChanges, sqlLiterals, approvedDdl, (cut,ddl) -> false, persist, advance);
    }

    static long apply(Iterable<Frame> frames, long confirmed, long durable, int maxChanges, boolean sqlLiterals,
                      String approvedDdl, DdlScope irrelevant, Persist persist, Advance advance) throws Exception {
        if (maxChanges < 1) throw new IllegalArgumentException("GAUSSDB_CDC_CHANGE_LIMIT_INVALID");
        if (later(confirmed, durable)) throw protocol("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL");
        long checkpoint = confirmed;
        String xid = null;
        int transactionChars = 0;
        var changes = new ArrayList<Change>();
        var ddl = new ArrayList<Frame>();
        for (Frame frame : frames) {
            long location = lsn(frame.location());
            String data = frame.data();
            if (data == null || data.length() > MAX_FRAME_CHARS) throw protocol("GAUSSDB_CDC_FRAME_INVALID");
            var begin = BEGIN.matcher(data);
            if (begin.matches()) {
                if (xid != null || !begin.group(1).equals(frame.xid())) throw protocol("GAUSSDB_CDC_TRANSACTION_INVALID");
                xid = frame.xid();
                continue;
            }
            if (xid == null || !xid.equals(frame.xid())) throw protocol("GAUSSDB_CDC_TRANSACTION_INVALID");
            var commit = COMMIT.matcher(data);
            if (commit.matches()) {
                if (!xid.equals(commit.group(1)) || !later(location, checkpoint))
                    throw protocol("GAUSSDB_CDC_COMMIT_INVALID");
                // If the slot trails the journal after a crash, find the exact durable boundary in the replay.
                if (later(location, durable) && later(durable, checkpoint))
                    throw protocol("GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING");
                if (!ddl.isEmpty()) {
                    var boundary = new DdlCommit(xid, location, List.copyOf(ddl), !changes.isEmpty());
                    boolean reviewedBoundary = location == durable && approvedDdl != null;
                    if (reviewedBoundary ? boundary.mixed() || !boundary.digest().equals(approvedDdl)
                            : !irrelevant.outsideCaptureScope(checkpoint,boundary)) throw new DdlBlocked(boundary);
                } else if (location == durable && later(durable, checkpoint) && approvedDdl != null) {
                    throw protocol("GAUSSDB_DDL_BOUNDARY_CHANGED");
                }
                if (later(location, durable)) {
                    persist.transaction(new Transaction(xid, location, List.copyOf(changes)));
                    durable = location;
                }
                if (location == durable && advance.to(location) != location)
                    throw protocol("GAUSSDB_CDC_SLOT_ADVANCE_UNVERIFIED");
                if (location == durable) approvedDdl = null;
                checkpoint = location;
                xid = null;
                changes.clear();
                ddl.clear();
                transactionChars = 0;
                continue;
            }
            transactionChars += data.length();
            if (changes.size() + ddl.size() == maxChanges || transactionChars > MAX_TRANSACTION_CHARS)
                throw protocol("GAUSSDB_CDC_TRANSACTION_TOO_LARGE");
            if (data.startsWith("table ")) {
                changes.add(GaussDbTextDecoding.change(data));
            } else {
                JsonNode row = json(data);
                if (GaussDbLogicalDdl.identify(row) != null) ddl.add(frame);
                else changes.add(change(row, sqlLiterals));
            }
        }
        return durable;
    }

    static Change change(String data) throws IOException {
        return change(data, false);
    }

    private static Change change(String data, boolean sqlLiterals) throws IOException {
        JsonNode row = json(data);
        if (GaussDbLogicalDdl.identify(row) != null) throw protocol("GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED");
        return change(row, sqlLiterals);
    }

    private static JsonNode json(String data) throws IOException {
        try {
            var row = Codec.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(data);
            if (row == null || !row.isObject()) throw protocol("GAUSSDB_CDC_FRAME_INVALID");
            return row;
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
            throw protocol("GAUSSDB_CDC_FRAME_INVALID");
        }
    }

    private static Change change(JsonNode row, boolean sqlLiterals) throws IOException {
        String relation = requiredText(row.get("table_name"));
        String operation = requiredText(row.get("op_type"));
        if (!operation.equals("INSERT") && !operation.equals("UPDATE") && !operation.equals("DELETE"))
            throw protocol("GAUSSDB_CDC_OPERATION_UNSUPPORTED");
        return new Change(relation, operation, columns(row, "columns", sqlLiterals), columns(row, "old_keys", sqlLiterals));
    }

    private static List<Column> columns(JsonNode row, String prefix, boolean sqlLiterals) throws IOException {
        JsonNode names = row.path(prefix + "_name"), types = row.path(prefix + "_type"), values = row.path(prefix + "_val");
        if (!names.isArray() || !types.isArray() || !values.isArray()
                || names.size() != types.size() || names.size() != values.size())
            throw protocol("GAUSSDB_CDC_TUPLE_INVALID");
        var columns = new ArrayList<Column>(names.size());
        var seen = new HashSet<String>();
        for (int i = 0; i < names.size(); i++) {
            String name = requiredText(names.get(i));
            JsonNode value = values.get(i);
            if (!seen.add(name) || (!value.isNull() && !value.isTextual()))
                throw protocol("GAUSSDB_CDC_TUPLE_INVALID");
            String raw = value.textValue();
            columns.add(new Column(name, requiredText(types.get(i)),
                    sqlLiterals && raw != null ? GaussDbTextDecoding.literal(raw) : raw));
        }
        return List.copyOf(columns);
    }

    private static String requiredText(JsonNode value) throws IOException {
        if (value == null || !value.isTextual() || value.textValue().isBlank()) throw protocol("GAUSSDB_CDC_FRAME_INVALID");
        return value.textValue();
    }

    private static long lsn(String value) throws IOException {
        if (value == null || !LSN.matcher(value).matches()) throw protocol("GAUSSDB_CDC_LSN_INVALID");
        return PostgresSourcePosition.parse(value);
    }

    private static boolean later(long left, long right) {
        return Long.compareUnsigned(left, right) > 0;
    }

    private static IOException protocol(String code) {
        return new IOException(code);
    }
}
