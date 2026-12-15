package io.github.rivomesh;

import java.util.*;
import java.sql.SQLException;
import java.time.Instant;
import com.fasterxml.jackson.annotation.JsonAnyGetter;
import io.github.rivomesh.api.SourceDiagnostic;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.PipelineFailure;

/** Stack locations only: exception messages may contain credentials, SQL or row values. */
public final class FailureDiagnostics {
    public static final String CONTEXT_PREFIX = "RIVOMESH_FAILURE_CONTEXT ";
    private FailureDiagnostics(){}
    public record Frame(String type, String method, int line) {}
    public record Cause(String relation, int parent, String type, Category category, String sqlState, Integer vendorCode, List<Frame> frames) {}
    public record Context(String at, String phase, String code, String subscriptionId, List<Cause> causes,
                          SourceColumnFailure.Detail sourceColumn, @JsonAnyGetter Map<String, Object> sourceDiagnostics) {}

    public static Context context(String phase, String code, String target, Throwable failure) {
        List<Cause> causes = new ArrayList<>();
        SourceColumnFailure.Detail sourceColumn = null;
        Map<String, Object> sourceDiagnostics = new LinkedHashMap<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        record Link(Throwable error, String relation, int parent) {}
        var pending = new ArrayDeque<Link>();
        if (failure != null) pending.add(new Link(failure,"ROOT",-1));
        while (!pending.isEmpty() && seen.size() < 6) {
            var link = pending.removeFirst();
            var cause = link.error();
            if (!seen.add(cause)) continue;
            int index = causes.size();
            if (cause.getCause()!=null) pending.addFirst(new Link(cause.getCause(),"CAUSE",index));
            if (cause instanceof SQLException batch && batch.getNextException()!=null)
                pending.addLast(new Link(batch.getNextException(),"JDBC_NEXT",index));
            var suppressed = cause.getSuppressed();
            for (int i=0; i<Math.min(2,suppressed.length); i++)
                pending.addLast(new Link(suppressed[i],"SUPPRESSED",index));
            if (cause instanceof SourceColumnFailure column && sourceColumn==null) sourceColumn=column.detail();
            if (cause instanceof SourceDiagnostic detail)
                sourceDiagnostics.putIfAbsent(detail.contextKey(), detail.contextFields());
            if (cause instanceof SourceDiagnostic.Evidence detail) {
                String key = detail.contextKey();
                if (key != null && key.matches("[a-z][A-Za-z0-9]{1,63}")
                        && !Set.of("at", "phase", "code", "subscriptionId", "causes", "sourceColumn").contains(key)) {
                    var value = detail.contextValue();
                    if (value != null) sourceDiagnostics.putIfAbsent(key, value);
                }
            }
            List<Frame> frames = Arrays.stream(cause.getStackTrace()).limit(index<4 ? 4 : 2)
                    .map(frame -> new Frame(identifier(frame.getClassName()),identifier(frame.getMethodName()),frame.getLineNumber()))
                    .toList();
            SQLException sql = cause instanceof SQLException detail ? detail : null;
            causes.add(new Cause(link.relation(),link.parent(),identifier(cause.getClass().getName()),category(cause),sqlState(sql),sql == null ? null : sql.getErrorCode(),frames));
        }
        return new Context(Instant.now().toString(),phase,code,target,List.copyOf(causes),sourceColumn,Map.copyOf(sourceDiagnostics));
    }

    public enum Category {
        DNS, CONNECT, TLS, CERTIFICATE, TIMEOUT, CONNECTION, AUTHORIZATION, CONSTRAINT,
        TRANSACTION_ROLLBACK, SQL_SYNTAX_OR_ACCESS, DATA, IO
    }

    private static Category category(Throwable cause) {
        if (cause instanceof java.net.UnknownHostException) return Category.DNS;
        if (cause instanceof java.net.ConnectException || cause instanceof java.net.NoRouteToHostException) return Category.CONNECT;
        if (cause instanceof java.security.cert.CertificateException || cause instanceof java.security.cert.CertPathValidatorException)
            return Category.CERTIFICATE;
        if (cause instanceof javax.net.ssl.SSLException) return Category.TLS;
        if (cause instanceof java.net.SocketTimeoutException || cause instanceof java.sql.SQLTimeoutException
                || cause instanceof java.util.concurrent.TimeoutException) return Category.TIMEOUT;
        if (cause instanceof java.io.IOException) return Category.IO;
        if (cause instanceof SQLException sql && sqlState(sql)!=null) return switch (sql.getSQLState().substring(0,2)) {
            case "08" -> Category.CONNECTION;
            case "28" -> Category.AUTHORIZATION;
            case "23" -> Category.CONSTRAINT;
            case "22" -> Category.DATA;
            case "40" -> Category.TRANSACTION_ROLLBACK;
            case "42" -> Category.SQL_SYNTAX_OR_ACCESS;
            default -> null;
        };
        return null;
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
