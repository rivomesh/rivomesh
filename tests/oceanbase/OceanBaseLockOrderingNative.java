import io.github.rivomesh.JdbcConnections;
import java.sql.*;
import java.util.*;

public final class OceanBaseLockOrderingNative {
    static final String URL=System.getenv("OB_TEST_URL"), PASSWORD=System.getenv("OB_TEST_PASSWORD");
    static final String JOB="(pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),transaction_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id))";
    static final String TABLE="(pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),snapshot_state VARCHAR(16),next_part INTEGER NOT NULL,row_count BIGINT NOT NULL,last_part_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id))";
    static final String OWNER="(table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL)";
    static final String SESSION="SELECT ID,PROXY_SESSID,@@autocommit FROM oceanbase.V$OB_SESSION WHERE ID=CONNECTION_ID()";
    static final String FORMAT=" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin";
    static final int LOCK_TIMEOUT=8000;

    public static void main(String[] args) throws Exception {
        if (URL == null || !URL.matches("jdbc:mysql://127\\.0\\.0\\.1:[0-9]{1,5}/\\?useSSL=false&connectTimeout=3000&socketTimeout=[0-9]{4,6}")
                || PASSWORD == null || !PASSWORD.matches("RmT9@[a-f0-9]{20}") || args.length == 0)
            throw new IllegalArgumentException("Private native fixture required");
        try (var admin=open("root")) {
            if (args[0].equals("seed-scope")) {
                if (args.length != 2 || !Set.of("ux11_fresh_", "ux11_wrong_").contains(args[1]))
                    throw new IllegalArgumentException("Unexpected fixture scope");
                seedScope(admin,args[1]);
                return;
            }
            if (args[0].equals("seed")) {
                setup(admin);
                return;
            }
            if (args[0].equals("serializable") || args[0].equals("repeatable")) {
                try (var holder=open("verify_writer");var actor=open("root")) {
                    holder.setTransactionIsolation(args[0].equals("serializable")
                            ? Connection.TRANSACTION_SERIALIZABLE : Connection.TRANSACTION_REPEATABLE_READ);
                    holder.setAutoCommit(false);
                    String rc=text(holder,"SELECT id FROM raw_lock_a.empty_data FORCE INDEX(PRIMARY) FOR UPDATE");
                    if (rc!=null) throw new AssertionError("Expected empty table");
                    execute(actor,"SET ob_query_timeout=1800000");
                    execute(actor,"SET ob_trx_lock_timeout=1000000");
                    try {
                        execute(actor,"INSERT INTO raw_lock_a.empty_data VALUES(8)");
                        System.out.println("PHANTOM_INSERT_COMMITTED_UNDER_" + args[0] + "_FULL_PRIMARY_SCAN");
                    } catch(SQLException observed) { System.out.println("RANGE_TEST_REJECTED "+observed.getErrorCode()+" "+observed.getSQLState()); }
                    holder.rollback();
                    execute(admin,"DELETE FROM raw_lock_a.empty_data WHERE id=8");
                }
                return;
            }
            if (!"True".equalsIgnoreCase(text(admin,"SELECT VALUE FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_lock_priority'")))
                throw new AssertionError("Native table parameter not enabled");
            verifyLock(args[0],admin);
        }
    }
    static Connection open(String name) throws SQLException {
        var db=JdbcConnections.open("com.mysql.cj.jdbc.Driver",URL,name+"@test",PASSWORD);
        execute(db,"SET ob_read_consistency='STRONG'");
        return db;
    }
    static void execute(Connection db,String sql) throws SQLException {
        try (var st=db.createStatement()) { st.execute(sql); }
    }
    static String text(Connection db,String sql) throws SQLException {
        try (var st=db.createStatement();var rs=st.executeQuery(sql)) {return rs.next()?rs.getString(1):null;}
    }
    static void ensure(boolean assertion,String context) { if(!assertion)throw new AssertionError(context); }
    static void setup(Connection db) throws SQLException {
        for(String schema:List.of("raw_lock_a","raw_lock_b","raw_lock_receipt","ux11_fresh_sales","ux11_fresh_billing","ux11_fresh_receipts",
                "ux11_wrong_sales","ux11_wrong_billing","ux11_wrong_receipts")) execute(db,"CREATE DATABASE "+schema);
        execute(db,"CREATE USER 'verify_writer'@'%' IDENTIFIED BY '"+PASSWORD+"'");
        execute(db,"GRANT SELECT,TRIGGER ON *.* TO 'verify_writer'@'%'");
        for(String schema:List.of("raw_lock_a","raw_lock_b","raw_lock_receipt","ux11_fresh_sales","ux11_fresh_billing","ux11_fresh_receipts",
                "ux11_wrong_sales","ux11_wrong_billing","ux11_wrong_receipts")) {
            execute(db,"GRANT SELECT,INSERT,UPDATE,DELETE,LOCK TABLES ON "+schema+".* TO 'verify_writer'@'%'");
        }
        execute(db,"CREATE TABLE raw_lock_a.empty_data(id BIGINT PRIMARY KEY)"+FORMAT);
        execute(db,"CREATE TABLE raw_lock_b.filled_data(id BIGINT PRIMARY KEY,payload VARCHAR(30) NOT NULL)"+FORMAT);
        execute(db,"INSERT INTO raw_lock_b.filled_data VALUES (1,'native')");
        execute(db,"CREATE TABLE raw_lock_receipt.fixture(id BIGINT PRIMARY KEY,checked INT NOT NULL)"+FORMAT);
        execute(db,"INSERT INTO raw_lock_receipt.fixture VALUES (1,0)");
        for(String prefix:List.of("ux11_fresh_","ux11_wrong_")) seedScope(db,prefix);
    }
    static void seedScope(Connection db,String prefix)throws SQLException {
        for(String schema:List.of(prefix+"billing",prefix+"sales")) {
            create(db,schema,"preloaded","(id BIGINT PRIMARY KEY,payload VARCHAR(30) NOT NULL)");
            create(db,schema,"_rivomesh_owner",OWNER);
        }
        execute(db,"INSERT INTO "+prefix+"billing.preloaded VALUES (1,'second') ON DUPLICATE KEY UPDATE payload=VALUES(payload)");
        execute(db,"INSERT INTO "+prefix+"sales.preloaded VALUES (1,'"+(prefix.equals("ux11_wrong_")?"wrong":"first")+
                "') ON DUPLICATE KEY UPDATE payload=VALUES(payload)");
        create(db,prefix+"receipts","rm_sink_job",JOB);
        create(db,prefix+"receipts","rm_sink_table",TABLE);
        System.out.println("PRELOADED_SCOPE_READY " + prefix);
    }
    static void create(Connection db,String schema,String table,String shape)throws SQLException {
        if ("1".equals(text(db,"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA='"+schema+"' AND TABLE_NAME='"+table+"'"))) return;
        System.out.println("PROVISION_START " + schema + "." + table);
        execute(db,"CREATE TABLE " + schema + "."+table+shape+FORMAT);
        System.out.println("PROVISION_COMPLETE " + schema + "." + table);
    }
    static void verifyLock(String mode,Connection admin) throws Exception {
        try(var holder=open("verify_writer");var racer=open("root")) {
            holder.setNetworkTimeout(Runnable::run,LOCK_TIMEOUT);
            String before=text(holder,SESSION);
            boolean initialAuto=mode.startsWith("auto");
            if(!initialAuto) holder.setAutoCommit(false);
            if(mode.equals("tx-catalog")) ensure(before.equals(text(holder,SESSION)),"Session identity before lock");
            long start=System.nanoTime();
            try {
                if(mode.equals("auto-separate")) {
                    execute(holder,"LOCK TABLES `raw_lock_a`.`empty_data` READ");
                    execute(holder,"LOCK TABLES `raw_lock_b`.`filled_data` READ");
                } else if (mode.equals("auto-filled-first")) {
                    execute(holder,"LOCK TABLES `raw_lock_b`.`filled_data` READ, `raw_lock_a`.`empty_data` READ");
                } else {
                    execute(holder,"LOCK TABLES `raw_lock_a`.`empty_data` READ, `raw_lock_b`.`filled_data` READ");
                }
            } catch(SQLException failure) {
                System.out.println("LOCK_REFUSED "+mode+" "+failure.getErrorCode()+" "+failure.getSQLState()+" "+(System.nanoTime()-start)/1_000_000+"ms");
                throw failure;
            }
            System.out.println("LOCK_ACQUIRED "+mode+" "+(System.nanoTime()-start)/1_000_000+"ms");
            if(initialAuto)holder.setAutoCommit(false);
            ensure(before.equals(text(holder,SESSION)),"Lock and receipt transactions must share physical session");
            ensure("native".equals(text(holder,"SELECT payload FROM raw_lock_b.filled_data WHERE id=1")),"Holder can read protected table");
            ensure("0".equals(text(holder,"SELECT COUNT(*) FROM raw_lock_a.empty_data")),"Holder can read empty table");
            execute(racer,"SET ob_query_timeout=1800000");
            execute(racer,"SET ob_trx_lock_timeout=1000000");
            blocked(racer,"INSERT INTO raw_lock_a.empty_data VALUES (9)");
            blocked(racer,"UPDATE raw_lock_b.filled_data SET payload='racer' WHERE id=1");
            execute(holder,"UPDATE raw_lock_receipt.fixture SET checked=1 WHERE id=1");
            ensure("0".equals(text(admin,"SELECT checked FROM raw_lock_receipt.fixture WHERE id=1")),"Receipt not implicitly committed");
            holder.rollback();
            ensure("0".equals(text(admin,"SELECT checked FROM raw_lock_receipt.fixture WHERE id=1")),"Receipt rollback retained");
            blocked(racer,"INSERT INTO raw_lock_a.empty_data VALUES (9)");
            execute(holder,"UPDATE raw_lock_receipt.fixture SET checked=1 WHERE id=1");
            holder.commit();
            ensure("1".equals(text(admin,"SELECT checked FROM raw_lock_receipt.fixture WHERE id=1")),"Receipt atomically committed");
            blocked(racer,"INSERT INTO raw_lock_a.empty_data VALUES (9)");
            execute(holder,"UNLOCK TABLES");
            execute(racer,"INSERT INTO raw_lock_a.empty_data VALUES (9)");
            execute(admin,"DELETE FROM raw_lock_a.empty_data WHERE id=9");
            execute(admin,"UPDATE raw_lock_receipt.fixture SET checked=0 WHERE id=1");
            System.out.println("PASS "+mode+" READ locks through rollback and commit; unlock allows former phantom");
        }
    }
    static void blocked(Connection db,String sql)throws SQLException {
        try { execute(db,sql); }
        catch(SQLException actual) {
            if(actual.getErrorCode()!=1205) throw actual;
            System.out.println("NATIVE_CONCURRENT_WRITE_BLOCKED_1205");
            return;
        }
        throw new AssertionError("Native READ lock missed concurrent write");
    }
}
