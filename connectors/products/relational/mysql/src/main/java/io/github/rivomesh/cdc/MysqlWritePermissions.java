package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.api.JdbcWritePermissions;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Collectors;

/** Observes writer grants through native statement planning. */
public final class MysqlWritePermissions implements JdbcWritePermissions, JdbcWritePermissions.Provider {
    private static final String MYSQL_INNODB_TABLE = """
            SELECT 1 FROM information_schema.TABLES
             WHERE BINARY TABLE_SCHEMA = ? AND BINARY TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'
            """;

    @Override public JdbcWritePermissions writePermissions(String product) {
        return "MYSQL".equals(product) || MysqlVariantProfile.known(product) ? this : null;
    }

    @Override public void inspect(Connection db, Destination target, JdbcPermissionReview review) {
        if (!review.available()) return;
        review.record(new Check(target.target(), null, "TARGET_DDL", State.NOT_ATTEMPTED, "MYSQL_CREATE_NOT_ATTEMPTED", "REVIEW_SCHEMA_GRANTS"));
        if (!review.available()) return;
        review.record(new Check(target.target(), target.metadata(), "RECEIPT_DML", State.NOT_ATTEMPTED,
                "MYSQL_RECEIPTS_NOT_ATTEMPTED", "REVIEW_TARGET_DML"));
        for (var destination : target.relations()) {
            if (!review.available()) return;
            String scope = destination.namespace() + "." + destination.table();
            try {
                if (!mysqlInnoDbBaseTable(db, destination)) {
                    review.record(new Check(target.target(), scope, "TARGET_DML", State.UNCONFIRMED,
                            "RELATION_MISSING_OR_UNSUPPORTED", "REVIEW_CATALOG"));
                    continue;
                }
                String tableName = mysqlName(destination.namespace(), destination.table());
                var columns = destination.columns().stream().map(MysqlLayoutSql::quote).toList();
                String values = String.join(",", java.util.Collections.nCopies(columns.size(), "NULL"));
                String assignments = columns.stream().map(column -> column + "=" + column).collect(Collectors.joining(","));
                try (var query = db.createStatement()) {
                    query.setQueryTimeout(1);
                    readPlan(review, query, "SELECT " + String.join(",", columns) + " FROM " + tableName + " LIMIT 0");
                    readPlan(review, query, "EXPLAIN INSERT INTO " + tableName + " (" + String.join(",", columns) + ") VALUES (" + values + ")");
                    readPlan(review, query, "EXPLAIN UPDATE " + tableName + " SET " + assignments + " WHERE 1=0");
                    readPlan(review, query, "EXPLAIN DELETE FROM " + tableName + " WHERE 1=0");
                }
                review.record(new Check(target.target(), scope, "TARGET_DML", State.OBSERVED, "MYSQL_DML_PLANS_OBSERVED", null));
            } catch (SQLException denied) {
                recordFailure(review, target.target(), scope, "TARGET_DML", "REVIEW_TARGET_DML", denied);
            }
        }
    }

    private static boolean mysqlInnoDbBaseTable(Connection db, Relation target) throws SQLException {
        try (var check = db.prepareStatement(MYSQL_INNODB_TABLE)) {
            check.setQueryTimeout(1);
            check.setString(1, target.namespace());
            check.setString(2, target.table());
            try (var relations = check.executeQuery()) { return relations.next(); }
        }
    }

    private static void readPlan(JdbcPermissionReview review, java.sql.Statement query, String statement) throws SQLException {
        if (!review.available()) throw new java.sql.SQLTimeoutException();
        try (var ignored = query.executeQuery(statement)) { /* Consume no business rows. */ }
    }

    private static void recordFailure(JdbcPermissionReview review, String target, String scope, String action, String remedy, SQLException denied) {
        boolean grantDenied = switch (denied.getErrorCode()) { case 1044, 1142, 1143, 1227 -> true; default -> false; };
        review.record(new Check(target, scope, action, grantDenied ? State.BLOCKED : State.UNCONFIRMED,
                grantDenied ? "RELATION_GRANTS_MISSING" : "MYSQL_PLAN_UNCONFIRMED", remedy));
    }

    private static String mysqlName(String database, String table) { return MysqlLayoutSql.quote(database) + "." + MysqlLayoutSql.quote(table); }

}
