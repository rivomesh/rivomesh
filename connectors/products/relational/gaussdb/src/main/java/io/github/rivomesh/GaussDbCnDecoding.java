package io.github.rivomesh;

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
    private static final Pattern BEGIN = Pattern.compile("BEGIN CSN: ([1-9][0-9]{0,19}) first_lsn: [0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}");
    private static final Pattern COMMIT = Pattern.compile("COMMIT XID: ([1-9][0-9]{0,19})");
    private static final int MAX_FRAME_BYTES = 4 * 1024 * 1024;
    private static final int MAX_TRANSACTION_BYTES = 32 * 1024 * 1024;
    private static final Set<String> QUOTED = Set.of("text", "varchar", "character varying", "json", "jsonb",
            "timestamp", "timestamptz", "timestamp without time zone", "timestamp with time zone", "nvarchar2", "clob");
    private static final Set<String> OPTIONALLY_QUOTED = Set.of("bytea", "date");
    private static final Set<String> ARRAYS = Set.of("text[]", "_text");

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

    Commit accept(ByteBuffer bytes, long wirePosition) throws IOException {
        int size = bytes.remaining();
        if (size == 0 || size > MAX_FRAME_BYTES) throw invalid("GAUSSDB_CDC_FRAME_INVALID");
        // The documented unbatched heartbeat has a tag followed by three eight-byte fields.
        if (size == 25 && bytes.get(bytes.position()) == 'h') return null;
        String data;
        try {
            data = StandardCharsets.UTF_8.newDecoder().decode(bytes).toString();
        } catch (CharacterCodingException error) {
            throw new IOException("GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8", error);
        }
        var begin = BEGIN.matcher(data);
        if (begin.matches()) {
            long next = csn(begin.group(1));
            if (currentCsn != 0 || Long.compareUnsigned(next, lastCsn) <= 0)
                throw invalid("GAUSSDB_CDC_CSN_ORDER_INVALID");
            currentCsn = next;
            return null;
        }
        if (currentCsn == 0) throw invalid("GAUSSDB_CDC_TRANSACTION_INVALID");
        var commit = COMMIT.matcher(data);
        if (commit.matches()) {
            if (wirePosition != currentCsn) throw invalid("GAUSSDB_CDC_COMMIT_CSN_MISMATCH");
            String xid = commit.group(1);
            String position = Long.toUnsignedString(currentCsn);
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
            String value=column.value(),type=column.type();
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
