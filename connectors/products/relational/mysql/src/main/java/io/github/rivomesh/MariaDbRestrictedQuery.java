package io.github.rivomesh;

import java.sql.Connection;
import java.util.Set;

/** MariaDB 11.4 shares the wire protocol, but not MySQL session variables or catalog nulls. */
public final class MariaDbRestrictedQuery extends MysqlRestrictedQuery {
    @Override public String product() { return "MARIADB"; }
    @Override public boolean connectionRolesOnly() { return true; }
    @Override String timeoutSetting() { return "SET SESSION max_statement_time = 3"; }
    @Override String generationExpression() { return "COALESCE(GENERATION_EXPRESSION, '')"; }
    @Override String accountCheck() {
        return """
                SELECT @@version LIKE '11.4.%', @@version LIKE '%MariaDB%',
                       BINARY DATABASE() = BINARY ?, BINARY SUBSTRING_INDEX(CURRENT_USER(), '@', 1) = BINARY ?,
                       CURRENT_ROLE() IS NULL, @@session.tx_read_only = 1
                """;
    }

    // Only use the saved-login path. Legacy reporting grants have different semantics.
    @Override public boolean secure(Connection db, StatementUse use, String database, String login,
                                    Select query, Set<TableScope> tables) { return false; }
}
