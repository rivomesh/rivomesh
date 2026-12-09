package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/** MySQL profile for comparing a preloaded target while it is protected from writes. */
final class MysqlExistingBaseline {
    private MysqlExistingBaseline() {}

    static void requireServer(Connection c)throws SQLException {
        try(Statement query=c.createStatement();ResultSet row=query.executeQuery("SELECT @@version")){
            if(!row.next()||!row.getString(1).matches("8\\.4\\.[0-9]+(?:[-+].*)?"))
                throw new IllegalStateException("TARGET_BASELINE_MYSQL84_REQUIRED");
        }
    }

    static void requirePlainTable(Connection c,String schema,String table)throws SQLException {
        try(var query=c.prepareStatement("""
                SELECT t.TABLE_TYPE='BASE TABLE' AND t.ENGINE='InnoDB'
                    AND NOT EXISTS (SELECT 1 FROM information_schema.PARTITIONS p
                        WHERE p.TABLE_SCHEMA=t.TABLE_SCHEMA AND p.TABLE_NAME=t.TABLE_NAME AND p.PARTITION_NAME IS NOT NULL)
                    AND NOT EXISTS (SELECT 1 FROM information_schema.TABLE_CONSTRAINTS k
                        WHERE k.TABLE_SCHEMA=t.TABLE_SCHEMA AND k.TABLE_NAME=t.TABLE_NAME AND k.CONSTRAINT_TYPE<>'PRIMARY KEY')
                    AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS a
                        WHERE a.TABLE_SCHEMA=t.TABLE_SCHEMA AND a.TABLE_NAME=t.TABLE_NAME
                        AND (a.GENERATION_EXPRESSION<>'' OR LOWER(a.EXTRA) LIKE '%on update%'))
                    AND 1=(SELECT COUNT(*) FROM information_schema.COLUMNS a
                        WHERE a.TABLE_SCHEMA=t.TABLE_SCHEMA AND a.TABLE_NAME=t.TABLE_NAME AND a.COLUMN_KEY='PRI')
                    AND EXISTS (SELECT 1 FROM information_schema.COLUMNS a WHERE a.TABLE_SCHEMA=t.TABLE_SCHEMA
                        AND a.TABLE_NAME=t.TABLE_NAME AND a.COLUMN_KEY='PRI' AND a.COLUMN_TYPE='bigint')
                FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=?
                """)){
            query.setString(1,schema);
            query.setString(2,table);
            try(var row=query.executeQuery()){
                if(!row.next()||!row.getBoolean(1))throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
    }

    static long lockAndCount(Connection c,String table,String key,RepairConnectionGuard guard)throws Exception {
        try(var query=c.createStatement(ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY)){
            // A full primary-index scan at REPEATABLE READ also locks gaps, including the empty table.
            query.setFetchSize(Integer.MIN_VALUE);
            try(var rows=query.executeQuery("SELECT "+key+" FROM "+table+" FORCE INDEX (PRIMARY) FOR UPDATE")){
                long count=0;
                while(rows.next()){
                    guard.verify();
                    count=Math.incrementExact(count);
                }
                return count;
            }
        }
    }
}
