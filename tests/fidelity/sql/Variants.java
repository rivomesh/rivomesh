package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetPairing;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;

public class Variants {
    static final String PROFILE="mysql-variant-v1";
    static Connection open(String port,String user) throws Exception {
        for(int i=0;;i++){
            try{return DriverManager.getConnection("jdbc:mysql://127.0.0.1:"+port+"/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectTimeout=1000",user,System.getenv("PAIR_PASS"));}
            catch(SQLException e){if(i==75)throw e;Thread.sleep(1000);}
        }
    }
    static List<String> read(Connection db,TableSchema t,String table)throws Exception{
        try(var q=db.createStatement();var r=q.executeQuery("SELECT * FROM "+table+" WHERE id=1")){
            if(!r.next())return null;
            var row=new ArrayList<String>();
            for(int i=0;i<t.columns.size();i++)row.add(MysqlTableRows.jdbc(t,i,r,i+1).value);
            assert !r.next();
            return row;
        }
    }
    static void apply(Connection db,TableSchema t,String target,List<String> before,List<String> after)throws Exception{
        for(int attempt=0;attempt<3;attempt++){
            var actual=read(db,t,target);
            if(Objects.equals(actual,after)){assert attempt>0;continue;}
            assert Objects.equals(actual,before);
            String sql=after==null?"DELETE FROM "+target+" WHERE id=1":
                before==null?"INSERT INTO "+target+" VALUES("+String.join(",",Collections.nCopies(after.size(),"?"))+")":
                "UPDATE "+target+" SET "+String.join(",",t.columns.stream().map(c->c.name+"=?").toList())+" WHERE id=1";
            try(var p=db.prepareStatement(sql)){
                if(after!=null)for(int i=0;i<after.size();i++){
                    var v=after.get(i);
                    if(v==null)p.setObject(i+1,null);
                    else switch(t.columns.get(i).type){
                        case BYTES -> p.setBytes(i+1,Base64.getDecoder().decode(v));
                        case UINT64,INT64,DECIMAL -> p.setBigDecimal(i+1,new java.math.BigDecimal(v));
                        default -> p.setString(i+1,v);
                    }
                }
                assert p.executeUpdate()==1;
                db.commit();
            }
        }
    }
    static void outbox(Connection db,String product,String login,String shape,String values,TableSchema t)throws Exception{
        var source=DatabaseSources.compatibleSnapshot(product);
        var cfg=new io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings(
            NativeSnapshots.login(db.getMetaData().getURL().replace("/?","/grid?"),login,System.getenv("PAIR_PASS")),
            "fixture",null,List.of("grid"),Map.of("grid",List.of("origin")));
        try(var q=db.createStatement()){
            db.setAutoCommit(true);
            q.execute("CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT)");
            q.execute("CREATE TABLE rm_cdc_origin(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,_rm_side VARCHAR(2),_rm_count INT,id "+shape+",PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side))");
            q.execute("INSERT INTO rm_cdc_head VALUES('origin','run',0)");
            q.execute("INSERT INTO origin VALUES(1,"+values+")");
            var expected=read(db,t,"origin");
            var events=new java.util.concurrent.LinkedBlockingQueue<SourceTransaction>();
            io.github.rivomesh.api.SourcePosition initial;
            try(var a=source.openChanges(cfg,"journal",16)){
                ((JournalBoundSource)a).bindGeneration("generation");
                var table=a.discover().getFirst();
                initial=a.position();
                try(var snapshot=a.snapshot(table)){
                    assert snapshot.baseline().equals(initial);
                    var observed=snapshot.next(2).getFirst().stream().map(c->c.value).toList(); assert observed.equals(expected):observed+" vs "+expected;
                }
            }
            db.setAutoCommit(false);
            q.execute("UPDATE rm_cdc_head SET last_seq=1");
            q.execute("INSERT INTO rm_cdc_origin SELECT 'run',1,1,'U0',3,o.* FROM origin o");
            q.execute("UPDATE origin SET "+String.join(",",t.columns.stream().skip(1).map(c->c.name+"=NULL").toList()));
            q.execute("INSERT INTO rm_cdc_origin SELECT 'run',1,1,'U1',3,o.* FROM origin o");
            q.execute("INSERT INTO rm_cdc_origin SELECT 'run',1,2,'D',3,o.* FROM origin o");
            q.execute("DELETE FROM origin");
            q.execute("INSERT INTO origin VALUES(1,"+values+")");
            q.execute("INSERT INTO rm_cdc_origin SELECT 'run',1,3,'I',3,o.* FROM origin o");
            db.commit();
            for(int attempt=0;attempt<2;attempt++){
                try(var a=source.openChanges(cfg,"journal",16)){
                    ((JournalBoundSource)a).bindGeneration("generation");
                    a.discover();
                    try(var stream=a.stream(initial,events::add)){
                        var tx=events.poll(15,java.util.concurrent.TimeUnit.SECONDS);
                        stream.check();
                        assert tx!=null && tx.changes.size()==3;
                        assert tx.changes.getFirst().before.stream().map(c->c.value).toList().equals(expected);
                        assert tx.changes.getFirst().after.stream().skip(1).allMatch(c->c.value==null);
                        assert tx.changes.get(1).operation==Change.Operation.DELETE;
                        assert tx.changes.getLast().after.stream().map(c->c.value).toList().equals(expected);
                        assert a.includes(a.position(),tx.id);
                    }
                }
            }
            if(product.equals("MARIADB")){
                q.execute("ALTER TABLE origin ADD unsupported DOUBLE");
                q.execute("CREATE TABLE rm_binlog_config(table_name VARCHAR(64) PRIMARY KEY,replica_id BIGINT,source_epoch VARCHAR(64))");
                q.execute("INSERT INTO rm_binlog_config VALUES ('origin',53421,'first')");
                db.commit();
                try(var unexpected=source.openChanges(cfg,"journal",16)){
                    throw new AssertionError("unexpected capture");
                }catch(IllegalArgumentException expectedFailure){
                    assert expectedFailure.getMessage().equals("MARIADB_BINLOG_COLUMN_UNSUPPORTED");
                }
            }
            System.out.println("PASS "+product+" outbox snapshot and full U/D/I replay");
        }
    }
    public static void main(String[] args)throws Exception{
        String product=args[0];
        JdbcTargetPairing pair=JdbcTargetPairings.find(product,product);
        assert pair.nativeTypeProfiles().equals(Set.of(PROFILE));
        assert JdbcTargetPairings.find(product,"MYSQL")==null;
        try(var db=open(args[1],args[2]);var q=db.createStatement()){
            if(product.equals("TIDB"))q.execute("CREATE DATABASE grid");
            q.execute("USE grid");
            System.out.println(product+" "+db.getMetaData().getDatabaseProductVersion()+" "+pair.checkConnection(db));
            try{JdbcTargetPairings.find("POLARDB","POLARDB").checkConnection(db);throw new AssertionError();}
            catch(IllegalStateException|SQLException expected){}
            String[] spec=switch(product){
                case "TIDB" -> new String[]{"bigint unsigned,b bit(3),rawval varbinary(8),dt datetime(6)","5,X'00ff','2026-12-29 00:00:00.000009'","b=3,rawval=X'ff0000'"};
                case "PERCONA_SERVER" -> new String[]{"bigint unsigned,rawval binary(4),amount decimal(12,2)","X'80',9999999999.99","amount=-0.01"};
                default -> new String[]{"int,note varchar(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,amount decimal(12,2)","'中😀',9999999999.99","note='',amount=-0.01"};
            };
            q.execute("CREATE TABLE origin(id "+spec[0]+", PRIMARY KEY(id))");
            var t=MysqlTableRows.describe(db,"grid","origin","");
            String ddl="("+String.join(",",t.columns.stream().map(c->c.name+" "+pair.nativeType(PROFILE,t,c).declaration()).toList())+",PRIMARY KEY(id))";
            q.execute("CREATE TABLE dest"+ddl);
            q.execute("CREATE TABLE reused LIKE origin");
            q.execute("CREATE TABLE narrow"+ddl.replace("DECIMAL(12,2)","DECIMAL(11,2)").replace("DATETIME(6)","DATETIME(3)"));
            try{pair.checkNativeTypes(PROFILE,db,"grid","narrow",t);throw new AssertionError(ddl);}
            catch(IllegalStateException expected){assert expected.getMessage().equals("TARGET_COLUMN_TYPE_MISMATCH");}
            db.setAutoCommit(false);
            for(String table:List.of("reused","dest")){
                pair.checkNativeTypes(PROFILE,db,"grid",table,t);
                q.execute("INSERT INTO origin VALUES (1,"+spec[1]+")");db.commit();
                var first=read(db,t,"origin");
                if(product.equals("PERCONA_SERVER"))assert first.get(1).equals("gAAAAA==");
                if(product.equals("TIDB"))assert first.getLast().endsWith("000009");
                apply(db,t,table,null,first);
                q.execute("DELETE FROM origin");db.rollback();
                assert read(db,t,"origin").equals(first);
                q.execute("UPDATE origin SET "+String.join(",",t.columns.stream().skip(1).map(c->c.name+"=NULL").toList()));db.commit();
                var empty=read(db,t,"origin");
                apply(db,t,table,first,empty);
                q.execute("DELETE FROM origin");db.commit();
                apply(db,t,table,empty,null);
                q.execute("INSERT INTO origin VALUES (1,"+spec[1]+")");db.commit();
                apply(db,t,table,null,first);
                q.execute("UPDATE origin SET "+spec[2]);db.commit();
                apply(db,t,table,first,read(db,t,"origin"));
                q.execute("DELETE FROM origin");db.commit();
            }
            if(!product.equals("PERCONA_SERVER"))outbox(db,product,args[2],spec[0],spec[1],t);
            System.out.println("PASS "+product+" create, reuse, null, rollback, replay, narrowing");
        }
    }
}
