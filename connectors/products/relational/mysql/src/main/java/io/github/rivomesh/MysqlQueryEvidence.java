package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.PipelineFailure;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** A blocked binlog Query event. The decoded statement is represented by its digest. */
public record MysqlQueryEvidence(String checkpointSha256, String transactionId, String serverUuid,
                                 String logFile, long startOffset, long endOffset, String defaultDatabase,
                                 String decodedSqlSha256, int decodedSqlBytes) {
    public static final String FAILURE_CODE = "DDL_PLAN_REQUIRED";
    private static final String INVALID = "MYSQL_QUERY_EVIDENCE_INVALID";
    private static final String UUID = "[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}";
    private static final Pattern SERVER = Pattern.compile(UUID);
    private static final Pattern TRANSACTION = Pattern.compile(UUID + ":[1-9][0-9]{0,18}");

    public MysqlQueryEvidence {
        if (!hash(checkpointSha256) || !hash(decodedSqlSha256) || transactionId == null
                || !TRANSACTION.matcher(transactionId).matches() || serverUuid == null
                || !SERVER.matcher(serverUuid).matches() || logFile == null
                || !logFile.matches("[A-Za-z0-9_.-]{1,255}") || startOffset < 4 || endOffset <= startOffset
                || endOffset > 0xffffffffL || decodedSqlBytes < 1 || (defaultDatabase != null
                && (defaultDatabase.isEmpty() || defaultDatabase.codePointCount(0, defaultDatabase.length()) > 64
                || defaultDatabase.codePoints().anyMatch(Character::isISOControl)))) {
            throw new IllegalArgumentException(INVALID);
        }
        Long.parseLong(transactionId.substring(transactionId.lastIndexOf(':') + 1));
    }

    private static boolean hash(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    public static boolean binds(MysqlQueryEvidence event, SourcePosition checkpoint) {
        if (event == null || checkpoint == null || checkpoint.getFormatVersion() != 1
                || !"MYSQL".equals(checkpoint.getSourceType())
                || !event.checkpointSha256.equals(Codec.sha256(Codec.encode(checkpoint)))) {
            return false;
        }
        String executed = checkpoint.getPayload().get("gtidSet");
        return executed != null && !Gtids.contains(executed, event.transactionId);
    }

    public SourcePosition positionAfter(SourcePosition checkpoint) {
        if (!binds(this, checkpoint)) throw new IllegalStateException(INVALID);
        return new SourcePosition(1, "MYSQL", checkpoint.getSourceId(), java.util.Map.of(
                "gtidSet", Gtids.union(checkpoint.getPayload().get("gtidSet"), transactionId),
                "serverUuid", serverUuid, "file", logFile, "offset", Long.toString(endOffset)));
    }

    static PipelineFailure stop(SourcePosition checkpoint, String gtid, String server, String file,
                                long start, long end, String database, String sql) {
        try {
            byte[] decoded = sql.getBytes(StandardCharsets.UTF_8);
            return new Blocked(new MysqlQueryEvidence(Codec.sha256(Codec.encode(checkpoint)),
                    gtid, server, file, start, end, database == null || database.isEmpty() ? null : database,
                    Codec.sha256(decoded), decoded.length));
        } catch (IllegalArgumentException invalid) {
            return new PipelineFailure(PipelineFailure.Phase.DDL, new IllegalStateException(FAILURE_CODE));
        }
    }

    public static MysqlQueryEvidence failedQuery(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof Blocked blocked) return blocked.evidence;
        }
        return null;
    }

    private static final class Blocked extends PipelineFailure {
        private final MysqlQueryEvidence evidence;

        private Blocked(MysqlQueryEvidence evidence) {
            super(Phase.DDL, new IllegalStateException(FAILURE_CODE));
            this.evidence = evidence;
        }
    }
}
