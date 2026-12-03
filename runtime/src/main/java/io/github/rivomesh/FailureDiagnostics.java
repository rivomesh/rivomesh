package io.github.rivomesh;

import java.util.*;
import java.sql.SQLException;
import java.time.Instant;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.PipelineFailure;

/** Stack locations only: exception messages may contain credentials, SQL or row values. */
public final class FailureDiagnostics {
    public static final String CONTEXT_PREFIX = "RIVOMESH_FAILURE_CONTEXT ";
    private FailureDiagnostics(){}
    public record Frame(String type, String method, int line) {}
    public record Cause(String type, String sqlState, Integer vendorCode, List<Frame> frames) {}
    public record Context(String at, String phase, String code, String subscriptionId, List<Cause> causes,
                          GaussDbLogicalDdl.Observation gaussDdl, SourceColumnFailure.Detail sourceColumn,
                          String sourceTable, GaussDbCnSlots.PositionEvidence gaussSlotPosition,
                          SqlServerCdcSource.RetentionEvidence sqlServerRetention) {}

    public static Context context(String phase, String code, String target, Throwable failure) {
        List<Cause> causes = new ArrayList<>();
        GaussDbLogicalDdl.Observation ddl = null;
        SourceColumnFailure.Detail sourceColumn = null;
        String sourceTable = null;
        GaussDbCnSlots.PositionEvidence gaussSlotPosition = null;
        SqlServerCdcSource.RetentionEvidence sqlServerRetention = null;
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.size() < 6 && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof GaussDbSqlDecoding.DdlBlocked blocked) ddl = GaussDbLogicalDdl.observe(blocked.commit());
            if (cause instanceof SourceColumnFailure column && sourceColumn==null) sourceColumn=column.detail();
            if (cause instanceof GaussDbCdcSource.TableProfileFailure table && sourceTable==null) sourceTable=table.table;
            if (cause instanceof GaussDbCnSlots.SlotAhead slot) gaussSlotPosition = slot.evidence;
            if (cause instanceof SqlServerCdcSource.RetentionGap gap) sqlServerRetention = gap.evidence;
            if (causes.size() == 4) continue;
            List<Frame> frames = Arrays.stream(cause.getStackTrace()).limit(4)
                    .map(frame -> new Frame(identifier(frame.getClassName()),identifier(frame.getMethodName()),frame.getLineNumber()))
                    .toList();
            SQLException sql = cause instanceof SQLException detail ? detail : null;
            causes.add(new Cause(identifier(cause.getClass().getName()),sqlState(sql),sql == null ? null : sql.getErrorCode(),frames));
        }
        return new Context(Instant.now().toString(),phase,code,target,List.copyOf(causes),ddl,sourceColumn,sourceTable,gaussSlotPosition,sqlServerRetention);
    }

    static String sqlState(SQLException sql) {
        String state = sql == null ? null : sql.getSQLState();
        return state != null && state.matches("[A-Z0-9]{5}") ? state : null;
    }

    private static String identifier(String value) {
        return value.matches("[A-Za-z0-9_.$<>]{1,160}") ? value : "UNKNOWN";
    }

    public static void emit(String phase, String code, String target, Throwable failure) {
        try { System.err.println(CONTEXT_PREFIX + Codec.encode(context(phase,code,target,failure))); }
        catch (RuntimeException ignored) { /* Diagnostics must not change failure handling. */ }
    }
    public static void targetPaused(String target,String code,Throwable failure){
        targetFailure("TARGET_PAUSED",target,code,failure);
    }
    public static void targetRetrying(String target,String code,Throwable failure){targetFailure("TARGET_RETRYING",target,code,failure);}
    public static void targetRetryCleared(String target){System.err.println("TARGET_RETRY_CLEARED "+target);}
    public static void journalFailure(PipelineFailure.Phase phase, Throwable failure) {
        System.err.println("PIPELINE_OWNER_FAILURE " + phase.name());
        causes(failure);
    }
    private static void targetFailure(String state,String target,String code,Throwable failure){
        System.err.println(state+" "+target+" "+code);
        emit(state,code,target,failure);
        causes(failure);
    }
    private static void causes(Throwable failure) {
        Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<Throwable,Boolean>());
        for(Throwable cause=failure;cause!=null&&seen.size()<8&&seen.add(cause);cause=cause.getCause()){
            System.err.println("  type="+cause.getClass().getName());
            if(cause instanceof java.sql.SQLException){java.sql.SQLException sql=(java.sql.SQLException)cause;String sqlState=sql.getSQLState();System.err.println("  sqlstate="+(sqlState!=null&&sqlState.matches("[A-Z0-9]{5}")?sqlState:"UNKNOWN")+" vendor="+sql.getErrorCode());}
            StackTraceElement[] stack=cause.getStackTrace();
            for(int i=0;i<Math.min(8,stack.length);i++)System.err.println("    at "+stack[i]);
        }
    }
}
