package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Connector-local primitive for signed BIGINT rows. Not a registered write provider.
 * Caller owns authorization, catalog visibility (including triggers), transaction and commit.
 */
final class MysqlWorkspaceRows {
    enum Result { UPDATED, UNCHANGED, CONFLICT }

    private MysqlWorkspaceRows() {}

    private static SQLFeatureNotSupportedException unsupported() {
        return new SQLFeatureNotSupportedException("WORKSPACE_ROW_UNSUPPORTED");
    }

    private static String quote(String name) throws SQLException {
        if (name == null || !name.matches("[a-zA-Z_][a-zA-Z0-9_]{0,63}")) throw unsupported();
        return "`" + name + "`";
    }

    static List<String> key(Connection db, String table) throws SQLException {
        if (db.getAutoCommit()) throw unsupported();
        // Acquire a metadata lock before checking the engine and key. It lasts until the transaction ends.
        try (var lock = db.createStatement()) {
            lock.executeQuery("SELECT * FROM " + quote(table) + " LIMIT 0").close();
        }
        try (var statement = db.prepareStatement("""
                SELECT s.index_name,s.column_name,s.sub_part,c.is_nullable,c.column_type,c.extra
                FROM information_schema.tables t
                JOIN information_schema.statistics s USING (table_schema,table_name)
                JOIN information_schema.columns c USING (table_schema,table_name,column_name)
                WHERE t.table_schema=DATABASE() AND BINARY t.table_name=BINARY ? AND t.engine='InnoDB'
                  AND t.table_type='BASE TABLE' AND s.non_unique=0 AND s.is_visible='YES'
                  AND NOT EXISTS (SELECT 1 FROM information_schema.triggers g
                      WHERE g.event_object_schema=t.table_schema AND g.event_object_table=t.table_name)
                  AND NOT EXISTS (SELECT 1 FROM information_schema.statistics x
                      WHERE x.table_schema=t.table_schema AND x.table_name=t.table_name
                      AND x.index_name=s.index_name AND x.expression IS NOT NULL)
                ORDER BY (s.index_name='PRIMARY') DESC,s.index_name,s.seq_in_index
                """)) {
            statement.setString(1,table);
            var names = new ArrayList<String>();
            try (var rs = statement.executeQuery()) {
                String index = null;
                while (rs.next()) {
                    if (index == null) index = rs.getString(1);
                    if (!index.equals(rs.getString(1))) {
                        if (!index.equals("PRIMARY")) throw unsupported();
                        break;
                    }
                    if (rs.getObject(3)!=null || !"NO".equals(rs.getString(4))
                            || !"bigint".equals(rs.getString(5)) || !rs.getString(6).isEmpty()) throw unsupported();
                    names.add(rs.getString(2));
                }
            }
            if (names.isEmpty() || names.size()>8) throw unsupported();
            return List.copyOf(names);
        }
    }

    static Result update(Connection db, String table, Map<String,Long> tuple, String field,
                         Long expected, Long replacement) throws SQLException {
        var names = key(db,table);
        if (tuple.size()!=names.size() || names.stream().anyMatch(n -> tuple.get(n)==null || n.equalsIgnoreCase(field)))
            throw unsupported();
        try (var check = db.prepareStatement("""
                SELECT column_type,extra FROM information_schema.columns
                WHERE table_schema=DATABASE() AND BINARY table_name=BINARY ? AND BINARY column_name=BINARY ?
                """)) {
            check.setString(1,table);
            check.setString(2,field);
            try (var rs = check.executeQuery()) {
                if (!rs.next() || !"bigint".equals(rs.getString(1)) || !rs.getString(2).isEmpty()) throw unsupported();
            }
        }
        var terms = new ArrayList<String>();
        for (var name : names) terms.add(quote(name)+"=?");
        String predicate = " WHERE "+String.join(" AND ",terms);
        String column = quote(field);
        String target = quote(table);
        try (var lock = db.prepareStatement("SELECT "+column+" FROM "+target+predicate+" FOR UPDATE")) {
            int i=0;
            for (var name : names) lock.setLong(++i,tuple.get(name));
            try (var rs=lock.executeQuery()) {
                if (!rs.next() || !Objects.equals(expected,rs.getObject(1,Long.class))) return Result.CONFLICT;
                if (rs.next()) throw unsupported();
            }
        }
        if (Objects.equals(expected,replacement)) return Result.UNCHANGED;
        try (var write = db.prepareStatement("UPDATE "+target+" SET "+column+"=?"+predicate+" AND "+column+" <=> ?")) {
            write.setObject(1,replacement,java.sql.Types.BIGINT);
            int i=1;
            for (var name : names) write.setLong(++i,tuple.get(name));
            write.setObject(++i,expected,java.sql.Types.BIGINT);
            if (write.executeUpdate()!=1) throw new SQLException("WORKSPACE_ROW_CONFLICT");
            return Result.UPDATED;
        }
    }
}
