package io.github.rivomesh;

import io.github.rivomesh.api.SourceDiagnostic;
import io.github.rivomesh.cdc.SourceColumnFailure;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** Frames the coordinator's ordered, unbatched JSON stream. */
final class GaussDbCnDecoding {
    private static final Pattern BEGIN = Pattern.compile("BEGIN[ \\t]+CSN:[ \\t]*([1-9][0-9]{0,19})[ \\t]+first_lsn:[ \\t]*[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}");
    private static final Pattern COMMIT = Pattern.compile("COMMIT[ \\t]+XID:[ \\t]*([1-9][0-9]{0,19})");
    private static final String LSN = "[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}";
    private static final Pattern HEARTBEAT = Pattern.compile("HeartBeat: latest_decode_lsn: " + LSN
            + ", latest_flush_lsn: " + LSN + ", latest_decoded_wal_time: "
            + "[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.][0-9]{1,6})?[+-][0-9]{2}(?::[0-9]{2})?");
    private static final int MAX_FRAME_BYTES = 4 * 1024 * 1024;
    private static final int MAX_TRANSACTION_BYTES = 32 * 1024 * 1024;
    private static final Set<String> QUOTED = Set.of("text", "varchar", "character varying", "json", "jsonb",
            "timestamp", "timestamptz", "timestamp without time zone", "timestamp with time zone", "nvarchar2", "clob");
    private static final Set<String> OPTIONALLY_QUOTED = Set.of("bytea", "date");
    private static final Set<String> ARRAYS = Set.of("text[]", "_text");

    private final java.nio.charset.CharsetDecoder utf8 = StandardCharsets.UTF_8.newDecoder();
    private final int maximumChanges;
    private final List<GaussDbSqlDecoding.Change> changes = new ArrayList<>();
    private final List<String> ddlFrames = new ArrayList<>();
    private long currentCsn, lastCsn;
    private int transactionBytes;

    GaussDbCnDecoding(int maximumChanges) {
        this.maximumChanges = maximumChanges;
    }

    record Commit(String xid, long csn, List<GaussDbSqlDecoding.Change> changes, GaussDbSqlDecoding.DdlCommit ddl) {}

    static final class DdlBlocked extends Exception implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "gaussDdl"; }
        @Override public Object contextValue() { return observation; }

        final GaussDbLogicalDdl.Observation observation;

        DdlBlocked(GaussDbSqlDecoding.DdlCommit commit, String code) {
            super(code);
            observation = GaussDbLogicalDdl.observeCsn(commit);
        }
    }

    static long csn(String value) {
        if (value == null || !value.matches("[1-9][0-9]{0,19}"))
            throw invalid("GAUSSDB_CDC_CSN_INVALID");
        try {
            return Long.parseUnsignedLong(value);
        } catch (NumberFormatException ignored) {
            throw invalid("GAUSSDB_CDC_CSN_INVALID");
        }
    }

    static long exportedSnapshotCsn(String hexadecimal) {
        if (hexadecimal == null || !hexadecimal.matches("[0-9A-Fa-f]{1,16}"))
            throw invalid("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
        return Long.parseUnsignedLong(hexadecimal, 16);
    }

    static final long SNAPSHOT_CSN_LOW_MASK = 0xffff_ffffL;
    static final String SNAPSHOT_CSN_UNPROVEN = "GAUSSDB_CDC_SNAPSHOT_CSN_UNPROVEN";

    static long resolveSnapshotCsn(long lowBits, long minimum, long maximum) {
        // The pinned transaction's full CSN must fit in this CN's active snapshot window.
        if (minimum == 0 || Long.compareUnsigned(maximum, minimum) < 0
                || Long.compareUnsigned(maximum - minimum, SNAPSHOT_CSN_LOW_MASK) > 0)
            throw invalid(SNAPSHOT_CSN_UNPROVEN);
        long candidate = (minimum & ~SNAPSHOT_CSN_LOW_MASK) | lowBits;
        if (Long.compareUnsigned(candidate, minimum) < 0) candidate += SNAPSHOT_CSN_LOW_MASK + 1;
        if (Long.compareUnsigned(candidate, minimum) < 0 || Long.compareUnsigned(candidate, maximum) > 0
                || Long.compareUnsigned(candidate, 1) <= 0)
            throw invalid(SNAPSHOT_CSN_UNPROVEN);
        return candidate;
    }

    static final class BoundaryFailure extends IllegalStateException implements SourceDiagnostic.Evidence {
        private final java.util.Map<String, String> fields;
        final long interruptedCsn, followingCsn;
        private final boolean noFrames;
        enum ReplayFailure { SLOT_BUSY, REOPEN, READ, TIMEOUT, FRAME, MISMATCH }
        private ReplayFailure replayFailure;
        private String replayFrame;
        private long expectedCsn, observedCsn;

        BoundaryFailure mismatch(String frame, long expected, long observed) {
            replayFrame = frame;
            expectedCsn = expected;
            observedCsn = observed;
            return failedReplay(ReplayFailure.MISMATCH);
        }

        BoundaryFailure failedReplay(ReplayFailure reason) {
            replayFailure = reason;
            return this;
        }

        boolean replayableAfter(long durable) {
            return noFrames && Long.compareUnsigned(interruptedCsn, durable) > 0
                    && Long.compareUnsigned(followingCsn, interruptedCsn) > 0;
        }

        BoundaryFailure(long next, long current, long last, long wire, int rows, int ddls) {
            super("GAUSSDB_CDC_CSN_ORDER_INVALID");
            interruptedCsn = current;
            followingCsn = next;
            noFrames = current != 0 && rows == 0 && ddls == 0;
            String kind = current != 0 ? "NESTED_BEGIN" : next == last ? "REPEATED_CSN" : "REGRESSED_CSN";
            var evidence = new java.util.HashMap<>(java.util.Map.of("kind",kind,"nextCsn",Long.toUnsignedString(next),
                    "currentCsn",Long.toUnsignedString(current),"lastCsn",Long.toUnsignedString(last),
                    "wirePosition",Long.toUnsignedString(wire)));
            if (current != 0) {
                evidence.put("openRows", Integer.toString(rows));
                evidence.put("openDdlFrames", Integer.toString(ddls));
            }
            fields = java.util.Map.copyOf(evidence);
        }

        BoundaryFailure(String boundary, int size, long wirePosition, long currentCsn) {
            super("GAUSSDB_CDC_TRANSACTION_INVALID");
            interruptedCsn = followingCsn = 0;
            noFrames = false;
            String kind;
            if (boundary.startsWith("BEGIN")) kind = "INVALID_BEGIN";
            else if (boundary.startsWith("COMMIT"))
                kind = COMMIT.matcher(boundary).matches() ? "ORPHAN_COMMIT" : "INVALID_COMMIT";
            else if (boundary.startsWith("{") || boundary.startsWith("[")) kind = "ORPHAN_JSON";
            else if (boundary.startsWith("h") || boundary.startsWith("HeartBeat")) kind = "HEARTBEAT_CANDIDATE";
            else kind = "UNKNOWN";
            fields = java.util.Map.of("kind", kind, "bytes", Integer.toString(size),
                    "wirePosition", Long.toUnsignedString(wirePosition),
                    "currentCsn", Long.toUnsignedString(currentCsn));
        }

        @Override public String contextKey() { return fields.containsKey("nextCsn") ? "gaussCnOrder" : "gaussCnFrame"; }
        @Override public Object contextValue() {
            if (replayFailure == null) return fields;
            var evidence = new java.util.HashMap<>(fields);
            evidence.put("replayFailure",replayFailure.name());
            if (replayFailure == ReplayFailure.MISMATCH && replayFrame != null) {
                evidence.put("replayFrame",replayFrame);
                evidence.put("expectedCsn",Long.toUnsignedString(expectedCsn));
                evidence.put("observedCsn",Long.toUnsignedString(observedCsn));
            }
            return java.util.Map.copyOf(evidence);
        }
        @Override public String failureCode() { return getMessage(); }
    }

    long openCsn() { return currentCsn; }
    boolean inTransaction() { return currentCsn != 0; }

    Commit accept(ByteBuffer bytes, long wirePosition) throws IOException {
        int size = bytes.remaining();
        if (size == 0 || size > MAX_FRAME_BYTES) throw invalid("GAUSSDB_CDC_FRAME_INVALID");
        // The documented unbatched heartbeat has a tag followed by three eight-byte fields.
        if (size == 25 && bytes.get(bytes.position()) == 'h') return null;
        String data;
        try {
            data = utf8.decode(bytes).toString();
        } catch (CharacterCodingException error) {
            throw new IOException("GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8", error);
        }
        // Only normalize framing whitespace. Never trim or split the row payload.
        String boundary = data.strip();
        // Text control frames carry no commit and must never move the durable CSN.
        if (boundary.startsWith("HeartBeat") && HEARTBEAT.matcher(boundary).matches()) return null;
        var begin = boundary.startsWith("BEGIN") ? BEGIN.matcher(boundary) : null;
        if (begin != null && begin.matches()) {
            long next = csn(begin.group(1));
            if (currentCsn != 0 || Long.compareUnsigned(next, lastCsn) <= 0)
                throw new BoundaryFailure(next,currentCsn,lastCsn,wirePosition,changes.size(),ddlFrames.size());
            currentCsn = next;
            return null;
        }
        var commit = boundary.startsWith("COMMIT") ? COMMIT.matcher(boundary) : null;
        if (currentCsn == 0 || boundary.startsWith("HeartBeat") || boundary.startsWith("BEGIN") ||
                (commit != null && !commit.matches())) {
            throw new BoundaryFailure(boundary, size, wirePosition, currentCsn);
        }
        if (commit != null) {
            if (wirePosition != currentCsn) throw invalid("GAUSSDB_CDC_COMMIT_CSN_MISMATCH");
            String xid = commit.group(1);
            String position = ddlFrames.isEmpty() ? null : Long.toUnsignedString(currentCsn);
            var ddl = ddlFrames.isEmpty() ? null : new GaussDbSqlDecoding.DdlCommit(xid,currentCsn,
                    ddlFrames.stream().map(frame -> new GaussDbSqlDecoding.Frame(position,xid,frame)).toList(),
                    !changes.isEmpty());
            var result = new Commit(xid,currentCsn,List.copyOf(changes),ddl);
            lastCsn = currentCsn;
            currentCsn = 0;
            transactionBytes = 0;
            changes.clear();
            ddlFrames.clear();
            return result;
        }
        transactionBytes += size;
        if (changes.size() + ddlFrames.size() == maximumChanges || transactionBytes > MAX_TRANSACTION_BYTES)
            throw invalid("GAUSSDB_CDC_TRANSACTION_TOO_LARGE");
        var decoded = GaussDbSqlDecoding.json(data);
        var ddl = GaussDbLogicalDdl.identify(decoded);
        if (ddl != null) {
            ddlFrames.add(data);
            return null;
        }
        var row = GaussDbSqlDecoding.change(decoded, false);
        changes.add(new GaussDbSqlDecoding.Change(row.relation(), row.operation(),
                values(row.relation(),row.columns()),values(row.relation(),row.oldKeys())));
        return null;
    }

    private static List<GaussDbSqlDecoding.Column> values(String relation,List<GaussDbSqlDecoding.Column> columns) {
        return columns.stream().map(column -> {
            // CN JSON carries SQL literals. A quoted 'null' is text, a bare null is SQL NULL.
            String value="null".equals(column.value()) ? null : column.value(),type=column.type();
            try {
                if (value != null && (QUOTED.contains(type)
                        || (OPTIONALLY_QUOTED.contains(type) && (value.startsWith("'") || value.startsWith("E'")))
                        || (ARRAYS.contains(type) && !(value.startsWith("{") || value.startsWith("["))))) {
                    value = textValue(value);
                }
            } catch (IllegalStateException invalid) {
                int dot=relation.indexOf('.');
                throw new SourceColumnFailure(invalid.getMessage(),
                        new SourceColumnFailure.Detail(dot>0?relation.substring(0,dot):null,relation.substring(dot+1),
                                column.name(),null,null,null,type),invalid);
            }
            return new GaussDbSqlDecoding.Column(column.name(),type,value);
        }).toList();
    }

    static String textValue(String input) {
        if (input == null) return null;
        boolean escapes = input.startsWith("E'");
        int from = escapes ? 2 : 1;
        if (!(escapes || input.startsWith("'")) || input.length() <= from || !input.endsWith("'"))
            throw invalid("GAUSSDB_CDC_CN_TEXT_FORMAT_UNSUPPORTED");
        var value = new StringBuilder(input.length() - from - 1);
        for (int i = from; i < input.length() - 1; i++) {
            char ch = input.charAt(i);
            if (ch == '\'' || escapes && ch == '\\') {
                if (i + 1 >= input.length() - 1 || input.charAt(++i) != ch)
                    throw invalid("GAUSSDB_CDC_CN_TEXT_FORMAT_UNSUPPORTED");
            }
            value.append(ch);
        }
        return value.toString();
    }

    static IllegalStateException invalid(String code) {
        return new IllegalStateException(code);
    }
}
