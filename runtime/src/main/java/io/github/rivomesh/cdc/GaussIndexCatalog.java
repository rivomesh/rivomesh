package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Resolves Gauss index column identities without parsing SQL rendered by the driver. */
final class GaussIndexCatalog {
    private GaussIndexCatalog() {}

    record Index(List<String> columns, boolean unique, boolean plain) {}

    static Map<String, Index> read(Connection connection, String schema, String table) throws SQLException {
        var attributes = new HashMap<Integer, String>();
        try (var query = connection.prepareStatement("""
                SELECT a.attnum, a.attname
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_class t ON t.oid = a.attrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = ? AND t.relname = ? AND a.attnum > 0 AND NOT a.attisdropped
                """)) {
            query.setString(1, schema);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) attributes.put(rows.getInt(1), rows.getString(2));
            }
        }

        var indexes = new HashMap<String, Index>();
        try (var query = connection.prepareStatement("""
                SELECT k.relname, CASE WHEN i.indisunique THEN 1 ELSE 0 END, i.indkey::text,
                       CASE WHEN i.indisvalid AND i.indisready AND i.indpred IS NULL AND i.indexprs IS NULL
                           AND k.relkind = 'i' AND m.amname IN ('btree', 'ubtree') THEN 1 ELSE 0 END
                FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_catalog.pg_class k ON k.oid = i.indexrelid
                JOIN pg_catalog.pg_am m ON m.oid = k.relam
                WHERE n.nspname = ? AND t.relname = ?
                """)) {
            query.setString(1, schema);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    List<String> columns = Arrays.stream(rows.getString(3).strip().split("\\s+"))
                            .map(Integer::valueOf).map(attributes::get).toList();
                    // Dolphin can send Boolean flags as "0"/"1", which the bundled driver misreads.
                    boolean plain = rows.getInt(4) == 1 && !columns.contains(null);
                    indexes.put(rows.getString(1), new Index(columns, rows.getInt(2) == 1, plain));
                }
            }
        }
        return indexes;
    }
}
