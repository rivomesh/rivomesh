package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** OceanBase CE MySQL user tenants. Use only the saved connection, never the sys tenant. */
public final class OceanBaseWorkspace {
    private OceanBaseWorkspace() {}

    public static final class Queries extends MysqlRestrictedQuery {
        @Override public String product() { return "OCEANBASE"; }
        @Override public boolean connectionRolesOnly() { return true; }
        @Override public boolean secure(Connection db, StatementUse use, String database, String login,
                                        Select query, Set<TableScope> tables) { return false; }

        @Override String accountCheck() {
            return """
                    SELECT VERSION() LIKE '%OceanBase_CE-v4.4.2.%', @@ob_compatibility_mode='MYSQL',
                           BINARY DATABASE()=BINARY ?, BINARY SUBSTRING_INDEX(CURRENT_USER(),'@',1)
                               =BINARY SUBSTRING_INDEX(?,'@',1),
                           effective_tenant_id()>1 AND @@ob_read_consistency='STRONG', @@tx_read_only=1
                    """;
        }
        @Override String timeoutSetting() { return "SET SESSION ob_query_timeout=3000000"; }
        @Override void beginRead(Connection db, StatementUse use) throws SQLException {
            execute(db,use,"SET SESSION ob_read_consistency='STRONG'");
            super.beginRead(db,use);
            execute(db,use,"START TRANSACTION READ ONLY");
        }
        @Override void protectRead(Connection db, StatementUse use, String table) throws SQLException {
            execute(db,use,"SELECT 1 FROM "+table+" LIMIT 0");
        }
    }

    public static final class Grid extends MysqlGrid {
        @Override String product() { return "OCEANBASE"; }
        @Override boolean signedLong(String type) { return "bigint(20)".equals(type); }
        @Override String versionCheck() {
            return "VERSION() LIKE '%OceanBase_CE-v4.4.2.%' AND @@ob_compatibility_mode='MYSQL' "
                    + "AND effective_tenant_id()>1 AND @@ob_read_consistency='STRONG'";
        }
        private static boolean triggerVisible(Connection db,String schema) throws SQLException {
            try(var st=db.createStatement(); var rows=st.executeQuery("SHOW GRANTS")) {
                while(rows.next()){
                    var parts=rows.getString(1).split(" ON ",2);
                    if(parts.length!=2 || !parts[0].startsWith("GRANT "))continue;
                    if(!parts[1].startsWith("*.* TO ") && !parts[1].startsWith(quote(schema)+".* TO "))continue;
                    if(parts[0].equals("GRANT ALL PRIVILEGES")
                            || java.util.Arrays.asList(parts[0].substring(6).split(", ")).contains("TRIGGER"))return true;
                }
            }
            return false;
        }
        @Override Source describe(Connection db,String schema,String table) throws SQLException {
            if(!schema.equals(db.getCatalog()))return null;
            quote(schema);
            quote(table);
            if(!globalPrivileges(db,Set.of("SELECT")) || !triggerVisible(db,schema) || unsafeLayout(db,schema,table))return null;
            // Filter each catalog independently. Joining the full virtual catalogs is unbounded.
            try(var st=db.prepareStatement("""
                    SELECT CONCAT(@@server_uuid,'/',effective_tenant_id(),'/',data_object_id,'/',last_ddl_time),object_id
                    FROM oceanbase.DBA_OBJECTS WHERE owner=DATABASE() AND object_name=?
                      AND BINARY owner=BINARY DATABASE() AND BINARY object_name=BINARY ?
                      AND object_type='TABLE' AND status='VALID' AND temporary='N'
                      AND object_id>0 AND data_object_id>0 AND last_ddl_time IS NOT NULL
                      AND @@server_uuid<>'' AND """+" "+versionCheck()+" LIMIT 2")){
                st.setQueryTimeout(3);
                st.setString(1,table);
                st.setString(2,table);
                String server,id;
                try(var rows=st.executeQuery()){
                    if(!rows.next())return null;
                    server=rows.getString(1);
                    id=rows.getString(2);
                    if(server==null || id==null || rows.next())return null;
                }
                return fields(db,schema,table,server,id);
            }
        }

        private Source fields(Connection db,String schema,String table,String server,String id) throws SQLException {
            try(var st=db.prepareStatement("""
                    SELECT ?,?,column_name,column_type,column_key,is_nullable,extra,column_default,
                           character_set_name,collation_name,character_maximum_length,
                           CASE WHEN column_key='PRI' THEN 'PRIMARY' END
                    FROM information_schema.columns
                    WHERE table_schema=DATABASE() AND table_name=?
                      AND BINARY table_schema=BINARY DATABASE() AND BINARY table_name=BINARY ?
                      AND EXISTS (SELECT 1 FROM information_schema.tables
                        WHERE table_schema=DATABASE() AND table_name=? AND table_type='BASE TABLE' AND engine='InnoDB')
                      AND NOT EXISTS (SELECT 1 FROM information_schema.triggers
                        WHERE event_object_schema=DATABASE() AND event_object_table=?)
                    ORDER BY ordinal_position LIMIT 65
                    """)){
                st.setQueryTimeout(3);
                st.setString(1,server);
                st.setString(2,id);
                for(int i=3;i<=6;i++)st.setString(i,table);
                return readColumns(st,schema,true);
            }
        }
    }

    public static final class Plan extends MysqlGridPlan {
        @Override String product() { return "OCEANBASE"; }
    }

    public static final class Writer extends MysqlGridWriter {
        @Override public String product() { return "OCEANBASE"; }
        @Override MysqlGrid grid() { return new Grid(); }
        @Override MysqlRestrictedQuery connector() { return new Queries(); }
        @Override void prepareTransaction(java.sql.Statement st) throws SQLException {
            st.execute("SET SESSION ob_read_consistency='STRONG',ob_query_timeout=3000000,ob_trx_timeout=10000000");
            st.execute("START TRANSACTION READ WRITE");
        }
    }
}
