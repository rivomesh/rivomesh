package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlQueryEvidence;
import io.github.rivomesh.api.SourceSchemaMigrationProvider;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

public final class MysqlDdlWorkflow implements SourceSchemaMigrationProvider {
    @Override public String sourceProduct() { return "MYSQL"; }
    @Override public String action() { return "MYSQL_DDL_APPLY"; }
    @Override public String pendingCode() { return JdbcMysqlSchemaMigration.MIGRATION_PENDING; }
    @Override public String unsupportedCode() { return "MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED"; }
    @Override public String appliedCode() { return "MYSQL_DDL_MIGRATION_APPLIED"; }

    @Override public boolean canReview(String failureCode) {
        return pendingCode().equals(failureCode) || MysqlQueryEvidence.FAILURE_CODE.equals(failureCode);
    }

    @Override public void validateApproval(String digest, String requestId) {
        JdbcMysqlSchemaMigration.validateApproval(digest, requestId);
    }

    @Override public Map<String, Object> review(Task task, long generation) throws Exception {
        return JdbcMysqlSchemaMigration.reviewNative(task, generation);
    }

    @Override public Map<String, Object> apply(Task task, long generation, String digest, String requestId,
                                               Runnable authorize) throws Exception {
        return JdbcMysqlSchemaMigration.applyNative(task, generation, digest, requestId, authorize);
    }

    @Override public void addReviewEvidence(Map<String, Object> state, Map<String, Object> evidence,
            Map<String, Object> report) {
        boolean pending = pendingCode().equals(state.get("errorCode"));
        boolean retained = evidence.get("blockedMysqlQueryEvent") instanceof Map<?, ?> proof
                && proof.get("event") instanceof MysqlQueryEvidence;
        if (pending || retained) report.put("mysqlDdlReviewAvailable", true);
    }

    @Override public List<Command> commands() {
        return List.of(
                new Command("plan-mysql-ddl", 4, "plan-mysql-ddl config.yml originalQueryFile|--binlog failureGeneration",
                        true, (task, args) -> "--binlog".equals(args[2])
                            ? review(task, Long.parseLong(args[3]))
                            : JdbcMysqlSchemaMigration.review(task, Path.of(args[2]), Long.parseLong(args[3]))),
                new Command("apply-mysql-ddl", 6,
                        "apply-mysql-ddl config.yml originalQueryFile|--binlog failureGeneration approvedSha256 requestUUID",
                        true, (task, args) -> "--binlog".equals(args[2])
                            ? apply(task, Long.parseLong(args[3]), args[4], args[5], () -> {})
                            : JdbcMysqlSchemaMigration.apply(task, Path.of(args[2]), Long.parseLong(args[3]), args[4], args[5])));
    }
}
