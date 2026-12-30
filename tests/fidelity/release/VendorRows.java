import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.fidelity.*;
import java.util.*;
import java.sql.*;
import static io.github.rivomesh.fidelity.NativeRows.Mode.*;

/** Disposable JDBC probes. Exercise actual driver metadata and images, never emulate a CDC reader. */
class VendorRows extends SqlMatrix {
    static Description shape(Connection c, NativeRows p,String dialect,String table)throws Exception{
        try(var q=c.createStatement();var r=q.executeQuery("SELECT * FROM "+table+" WHERE 1=0")){
            var m=r.getMetaData();
            for(int i=1;i<=m.getColumnCount();i++)
                System.out.println(table+" "+m.getColumnLabel(i)+" "+m.getColumnTypeName(i)+" "+m.getPrecision(i)+","+m.getScale(i));
            if (p.product().equals("SAP_HANA")) {
                // Resolve at runtime to keep the frozen earlier-JAR probe compilable.
                var scope=new Scope(p.product(),c.getMetaData().getDatabaseProductVersion(),dialect,"SINGLE",
                                    table.toUpperCase(Locale.ROOT),"1");
                return (Description)p.getClass().getMethod("inspectTable",Connection.class,Scope.class,
                    ResultSetMetaData.class,Map.class).invoke(p,c,scope,m,Map.of("primaryKey",m.getColumnLabel(1)));
            }
            return p.inspect(new Scope(p.product(),c.getMetaData().getDatabaseProductVersion(),dialect,"SINGLE",table,"1"),
                m,Map.of("primaryKey",m.getColumnLabel(1)));
        }
    }
    static List<String> raw(Connection c,String table)throws Exception{
        var out=new ArrayList<String>();
        try(var q=c.createStatement();var r=q.executeQuery("SELECT * FROM "+table+" ORDER BY id")){
            while(r.next())for(int i=1;i<=r.getMetaData().getColumnCount();i++)out.add(r.getString(i));
        }
        return out;
    }
    public static void main(String[] a)throws Exception{
        var props=new Properties();props.put("user",a[1]);props.put("password",System.getenv("FD_PASSWORD"));
        var d=(Driver)Class.forName(a[2]).getConstructor().newInstance();
        try(var c=d.connect(a[0],props);var q=c.createStatement()){
            c.setAutoCommit(false);
            var p=providers.get(a[3]);
            System.out.println(c.getMetaData().getDatabaseProductVersion()+" "+c.getMetaData().getDriverVersion());
            String route=a[5],phase=a[6];
            String suffix=route.equals("DB2_READ_LOG_V1")?"_log":"";
            if (a[3].equals("IBM_DB2")) {
                String run=System.getenv("FD_DB2_RUN");
                if (run!=null) {
                    if (!run.matches("[a-f0-9]{10}")) throw new IllegalArgumentException("invalid fixture");
                    suffix+="_"+run;
                }
            }
            String src="fd_origin"+suffix,dst="fd_dest"+suffix;
            if(Set.of("GAUSSDB","OPENGAUSS").contains(a[3])){
                if(phase.equals("init"))q.execute("CREATE SCHEMA fdsample");
                q.execute("SET search_path TO fdsample");
            }
            if(phase.equals("init")){
                for(String table:List.of(src,dst))q.execute("CREATE TABLE "+table+"("+a[7]+")");
                q.execute("INSERT INTO "+src+" VALUES(1,"+a[8]+")");
                q.execute("INSERT INTO "+src+"(id) VALUES(2)");
                c.commit();
            }
            var from=shape(c,p,a[4],src);var to=shape(c,p,a[4],dst);
            var f=from.root().children();
            var mode=route.equals("DB2_READ_LOG_V1")?INCREMENTAL:BOTH;
            var codec=p.plan(route,mode,from,to,p,f,true);
            assert codec.grade()==Grade.EXACT;
            reject("DECODER_DRIFT",()->p.plan(route,mode,from,to,p,f.subList(1,f.size()),true));
            var drift=new ArrayList<>(f);drift.set(1,f.getLast());
            reject("DECODER_DRIFT",()->p.plan(route,mode,from,to,p,drift,true));
            System.out.println("PASS "+route+" missing and mismatched decoder image refused");
            if(phase.equals("init")){
                q.execute("DELETE FROM "+src);c.rollback();
                for(int i=1;i<=2;i++)apply(c,codec,to,dst,null,row(c,codec,src,i));
            }else{
                assert raw(c,src).equals(raw(c,dst));
                if(phase.equals("update")){
                    var before=row(c,codec,src,1);
                    q.execute("UPDATE "+src+" SET "+a[9]+" WHERE id=1");c.commit();
                    var after=row(c,codec,src,1);
                    assert !before.equals(after);
                    String lossy=switch(a[3]){
                        case "ORACLE" -> "lobval=to_clob('truncated')";
                        case "SQLSERVER" -> "tz=cast(tz as datetimeoffset(6)),v=N'next'";
                        case "DM" -> "note='?'";
                        case "GBASE_8S" -> "n=2.50,dt='2026-12-29 01:02:03.12300'";
                        case "SAP_HANA" -> "n=round(n,2)";
                        case "GAUSSDB" -> "n=round(n,2)";
                        default -> null;
                    };
                    if(lossy!=null){
                        try(var lookup=c.prepareStatement("SELECT "+codec.selectList()+" FROM "+dst+" WHERE id=1");
                            var bad=c.prepareStatement("UPDATE "+dst+" SET "+lossy+" WHERE id=1")){
                            reject("READBACK_MISMATCH",()->codec.apply(lookup,bad,before,after));
                        }
                        assert row(c,codec,dst,1).equals(before);
                        System.out.println("PASS "+a[3]+" lossy update rejected and rolled back");
                    }
                    if(a[3].equals("OPENGAUSS")){
                        var scope=to.scope();
                        var other=new Scope(a[3],scope.version(),"A","SINGLE",dst,"1");
                        reject("DIALECT",()->p.plan(route,mode,from,new Description(1,other,to.root()),p,f,true));
                        System.out.println("PASS PG empty string preserved and A mode rejected");
                    }
                    if (a[3].equals("GBASE_8S")) {
                        // SERIAL is immutable even when the value does not change. Check the full image
                        // around a statement that changes only the MONEY field.
                        assert before.getFirst().equals(after.getFirst()) && before.subList(2,4).equals(after.subList(2,4));
                        try(var lookup=c.prepareStatement("SELECT * FROM "+dst+" WHERE id=?");
                            var change=c.prepareStatement("UPDATE "+dst+" SET n=? WHERE id=?")){
                            lookup.setInt(1,Integer.parseInt(before.getFirst()));
                            change.setBigDecimal(1,new java.math.BigDecimal(after.get(1)));
                            change.setInt(2,Integer.parseInt(before.getFirst()));
                            for(int attempt=0;attempt<3;attempt++){
                                assert codec.apply(lookup,change,before,after)==(attempt==0);
                                c.commit();
                            }
                        }
                    } else apply(c,codec,to,dst,before,after);
                }else if(phase.equals("delete")){
                    var before=row(c,codec,src,2);
                    q.execute("DELETE FROM "+src+" WHERE id=2");c.commit();
                    apply(c,codec,to,dst,before,null);
                }else if(!phase.equals("verify"))throw new AssertionError();
            }
            var expected=raw(c,src);
            assert expected.size()==f.size()*(phase.equals("init")||phase.equals("update")?2:1);
            assert expected.equals(raw(c,dst));
            c.commit();
            System.out.println("PASS "+a[3]+" "+route+" "+phase+" native JDBC equality "+expected.size()+" fields");
        }
    }
}
