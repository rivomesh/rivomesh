package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;

import java.util.ArrayList;
import java.util.List;

/** Protected statement evidence attached to a workspace audit event. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record WorkspaceSqlDetail(String statement, List<Result> results, boolean moreResults, boolean previewLimited,
                          WriteResult write, List<JdbcWorkspaceWriteProvider.StatementEvidence> batchStatements) {
    WorkspaceSqlDetail(String statement, List<Result> results, boolean moreResults, boolean previewLimited,
                       WriteResult write) {
        this(statement, results, moreResults, previewLimited, write, null);
    }

    // Enclosing audit records may be logged. Only the authorized JSON view should expose evidence.
    @Override public String toString() { return "WorkspaceSqlDetail[redacted]"; }

    private static final int MAX_ROWS = 10;
    private static final int MAX_TEXT = 24_576;
    private static final int MAX_CELL = 1024;

    record Origin(String eventId, String nodeId, String storeId, long sequence, String hash) {
        Origin {
            if (eventId == null || !eventId.matches("[a-f0-9-]{36}")
                    || nodeId == null || !nodeId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || storeId == null || !storeId.matches("[a-f0-9-]{36}")
                    || sequence < 1 || hash == null || !hash.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("AUDIT_SQL_ORIGIN_INVALID");
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Result(List<String> columns, List<List<String>> rows, Integer affectedRows) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record WriteResult(JdbcWorkspaceWriteProvider.State outcome, String code, Integer statementAffectedRows,
                       String sqlState, List<JdbcWorkspaceWriteProvider.Parameter> parameters,
                       JdbcWorkspaceWriteProvider.SqlFailure failure) {}

    static WorkspaceSqlDetail workspaceWrite(JdbcWorkspaceWriteProvider.Outcome execution) {
        var statement = execution.statement();
        if (!execution.batch().isEmpty()) {
            var rows = execution.batch().stream().map(JdbcWorkspaceWriteProvider.StatementEvidence::affectedRows)
                    .filter(java.util.Objects::nonNull).reduce(Integer::sum).orElse(null);
            var sqlState = execution.batch().getLast().sqlState();
            var result = new WriteResult(execution.state(), execution.code(), rows, sqlState, List.of(), execution.failure());
            return new WorkspaceSqlDetail(null, List.of(), false, false, result, execution.batch());
        }
        if (statement == null) return null;
        var result = new WriteResult(execution.state(), execution.code(), statement.affectedRows(),
                statement.sqlState(), statement.parameters(), execution.failure());
        return new WorkspaceSqlDetail(statement.sql(), List.of(), false, false, result);
    }

    static WorkspaceSqlDetail statementOnly(String statement) {
        return new WorkspaceSqlDetail(statement, List.of(), false, false, null);
    }

    static WorkspaceSqlDetail restricted(String statement, ConnectionQuery.Result execution) {
        var columns = execution.columns().stream().map(ConnectionQuery.OutputColumn::name).toList();
        var result = new NativeSqlWorkspace.Tabular(columns, execution.rows(), null, execution.truncated());
        return completed(statement, new NativeSqlWorkspace.Execution(List.of(result), 0, false));
    }

    static WorkspaceSqlDetail completed(String statement, NativeSqlWorkspace.Execution execution) {
        var preview = new Preview();
        var results = new ArrayList<Result>();
        for (var result : execution.results()) {
            if (result.affectedRows() != null) {
                results.add(new Result(List.of(), List.of(), result.affectedRows()));
            } else {
                int count = Math.min(preview.rowsRemaining, result.rows().size());
                var columns = result.columns().stream().map(preview::text).toList();
                var rows = result.rows().subList(0, count).stream()
                        .map(row -> row.stream().map(preview::text).toList()).toList();
                results.add(new Result(columns, rows, null));
                preview.rowsRemaining -= count;
                preview.limited |= count < result.rows().size() || result.truncated();
            }
        }
        return new WorkspaceSqlDetail(statement, List.copyOf(results), execution.moreResults(), preview.limited, null);
    }

    private static final class Preview {
        int rowsRemaining = MAX_ROWS;
        int remaining = MAX_TEXT;
        boolean limited;

        String text(String value) {
            if (value == null) return null;
            int length = Math.min(remaining, MAX_CELL);
            if (value.length() <= length) {
                remaining -= value.length();
                return value;
            }
            limited = true;
            if (length > 0 && Character.isHighSurrogate(value.charAt(length - 1))) length--;
            remaining -= length;
            return value.substring(0, length) + "…";
        }
    }
}
