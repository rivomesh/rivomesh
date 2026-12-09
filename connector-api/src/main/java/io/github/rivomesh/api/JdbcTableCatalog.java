package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Read a bounded, lexically ordered page of visible relation names. */
@FunctionalInterface
public interface JdbcTableCatalog {
    record Page(String namespace, String after, int limit, List<String> included, List<String> excluded) {
        public Page {
            included = List.copyOf(included);
            excluded = List.copyOf(excluded);
        }
    }

    List<String> tables(Connection connection, Page page) throws SQLException;
}
