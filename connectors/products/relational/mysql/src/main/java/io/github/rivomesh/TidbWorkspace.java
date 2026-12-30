package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;

/** TiDB 8.5. MySQL wire compatibility does not imply InnoDB session or catalog semantics. */
public final class TidbWorkspace {
    private static final String PRODUCT = "TIDB";
    private static final String VERSION = "@@version LIKE '%-TiDB-v8.5.%' AND @@version_comment LIKE 'TiDB Server%'";
    private TidbWorkspace() {}

    public static final class Queries extends MysqlRestrictedQuery {
        @Override public String product() { return PRODUCT; }
        @Override public boolean connectionRolesOnly() { return true; }
        @Override public boolean secure(Connection db, StatementUse use, String database, String login,
                                        Select query, Set<TableScope> tables) { return false; }
        @Override void beginRead(Connection db, StatementUse use) throws SQLException {
            // SET TRANSACTION READ ONLY is a noop on TiDB. Use an enforced snapshot transaction.
            // The SQL node clock may run ahead of PD. Obtain the snapshot from the timestamp oracle.
            execute(db,use,"START TRANSACTION");
            execute(db,use,"SET @rivo_read_ts=@@tidb_current_ts");
            db.rollback();
            execute(db,use,"START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO(@rivo_read_ts)");
        }
        @Override String accountCheck() {
            return "SELECT "+VERSION+", @@tidb_current_ts > 0, BINARY DATABASE()=BINARY ?, "
                    +"BINARY SUBSTRING_INDEX(CURRENT_USER(),'@',1)=BINARY ?, CURRENT_ROLE()='NONE', @@autocommit=0";
        }
        @Override void protectRead(Connection db, StatementUse use, String table) throws SQLException {
            execute(db,use,"SELECT 1 FROM "+table+" LIMIT 0");
        }
    }

    public static final class Grid extends MysqlGrid {
        @Override String product() { return PRODUCT; }
        @Override String versionCheck() { return VERSION; }
        @Override Source describe(Connection db,String schema,String table) throws SQLException {
            if(!schema.equals(db.getCatalog()))return null;
            quote(schema);
            quote(table);
            // A schema-scoped grant cannot establish absence of incoming cross-database foreign keys.
            if(!globalPrivileges(db,Set.of("SELECT")) || unsafeLayout(db,schema,table))return null;
            var source=columns(db,schema,table,true,"@@hostname,b.tidb_table_id","",
                    """
                    AND @@tidb_enable_metadata_lock=1 AND b.tidb_pk_type='CLUSTERED'
                    AND b.tidb_row_id_sharding_info='NOT_SHARDED(PK_IS_HANDLE)'
                    AND b.create_options=''
                    """);
            if(source==null || source.identity()==null)return null;
            // Never join the DDL history to each column. Bound history reads even on a busy cluster.
            // An incomplete history or a pending job cannot establish this table incarnation.
            var id=source.identity();
            try(var st=db.prepareStatement("""
                    SELECT schema_id,job_id,create_time,state,job_type,schema_state
                    FROM information_schema.ddl_jobs
                    WHERE db_name=? AND table_name=? AND table_id=? LIMIT 65
                    """)){
                st.setQueryTimeout(3);
                st.setString(1,schema);
                st.setString(2,table);
                st.setLong(3,Long.parseLong(id.table()));
                String birth=null;
                int count=0;
                long latestJob=0;
                try(var jobs=st.executeQuery()){
                    while(jobs.next()){
                        if(++count>64 || !"synced".equals(jobs.getString(4)))return null;
                        latestJob=Math.max(latestJob,jobs.getLong(2));
                        if(!"create table".equals(jobs.getString(5)))continue;
                        if(birth!=null || !"public".equals(jobs.getString(6)) || jobs.getString(3)==null)return null;
                        birth=id.storage()+"/"+jobs.getLong(1)+"/"+jobs.getLong(2)+"/"+jobs.getString(3);
                    }
                }
                return birth==null ? null : new Source(source.key(),source.columns(),
                        new Identity(id.database(),id.table(),birth+"/"+latestJob,id.fingerprint()));
            }
        }


    }
    public static final class Plan extends MysqlGridPlan {
        @Override String product() { return PRODUCT; }
    }
    public static final class Writer extends MysqlGridWriter {
        @Override public String product() { return PRODUCT; }
        @Override MysqlGrid grid() { return new Grid(); }
        @Override MysqlRestrictedQuery connector() { return new Queries(); }
        @Override protected boolean rejectsWarning(java.sql.SQLWarning warning) {
            // Disabling the cache reports a planning notice on every prepared statement.
            for(var w=warning;w!=null;w=w.getNextWarning()){
                if(w.getErrorCode()!=1105 || !"skip prepared plan-cache: plan cache is disabled".equals(w.getMessage()))
                    return true;
            }
            return false;
        }
        @Override void prepareTransaction(Statement st) throws SQLException {
            st.execute("SET SESSION tidb_txn_mode='pessimistic',tidb_disable_txn_auto_retry=1,tidb_retry_limit=0,"
                    +"tidb_enable_prepared_plan_cache=0,tidb_enable_async_commit=0,tidb_enable_1pc=0,innodb_lock_wait_timeout=2,lock_wait_timeout=2");
            try(var rows=st.executeQuery("SELECT @@tidb_txn_mode='pessimistic' AND @@tidb_disable_txn_auto_retry=1 "
                    +"AND @@tidb_enable_prepared_plan_cache=0 AND @@tidb_retry_limit=0 AND @@tidb_enable_async_commit=0 AND @@tidb_enable_1pc=0")){
                if(!rows.next() || !rows.getBoolean(1))throw new SQLException("Unsupported transaction settings");
            }
        }
    }
}
