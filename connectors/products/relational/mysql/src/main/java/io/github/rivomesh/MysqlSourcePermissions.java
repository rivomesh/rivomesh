package io.github.rivomesh;

import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcPermissionReview.Check;
import io.github.rivomesh.api.JdbcPermissionReview.State;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.List;
import java.util.stream.Collectors;

final class MysqlSourcePermissions {
    private MysqlSourcePermissions() {}

    static void inspect(Connection connection, List<TableSchema> tables, JdbcPermissionReview review) {
        review.record(new Check(null, null, "CDC", State.NOT_ATTEMPTED,
                "MYSQL_BINLOG_NOT_READ", "VERIFY_BINLOG_AND_RESUME"));
        for (TableSchema table : tables) {
            if (!review.available()) return;
            String scope = table.database + "." + table.name;
            String relation = MysqlTableRows.quote(table.database) + "." + MysqlTableRows.quote(table.name);
            String columns = table.columns.stream().map(column -> MysqlTableRows.quote(column.name))
                    .collect(Collectors.joining(","));
            try (var query = connection.createStatement()) {
                query.setQueryTimeout(1);
                try (var ignored = query.executeQuery("SELECT * FROM " + relation + " LIMIT 0")) {}
                if (!review.available()) throw new SQLTimeoutException();
                try (var ignored = query.executeQuery("SELECT " + columns + " FROM " + relation + " LIMIT 0")) {}
                review.record(new Check(null, scope, "SOURCE_READ", State.OBSERVED, "MYSQL_SELECT_PLAN_OBSERVED", null));
            } catch (SQLException failure) {
                boolean denied = switch (failure.getErrorCode()) {
                    case 1044, 1142, 1143, 1227 -> true;
                    default -> false;
                };
                review.record(new Check(null, scope, "SOURCE_READ", denied ? State.BLOCKED : State.UNCONFIRMED,
                        denied ? "RELATION_GRANTS_MISSING" : "MYSQL_PLAN_UNCONFIRMED", "REVIEW_SOURCE_SELECT"));
            }
        }
    }
}
