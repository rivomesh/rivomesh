import io.github.rivomesh.fidelity.*;
import java.util.*;
import java.sql.*;
import io.github.rivomesh.api.FidelityProvider.*;

class GaussCross extends VendorRows {
    public static void main(String[] a)throws Exception{
        var src=providers.get("GAUSSDB");
        var dst=providers.get("POSTGRESQL");
        var props=new Properties();
        props.put("user",a[1]);props.put("password",System.getenv("FD_PASSWORD"));
        var driver=(Driver)Class.forName(a[2]).getConstructor().newInstance();
        try(var c=driver.connect(a[0],props);
            var pg=new org.postgresql.Driver().connect(a[3],props);
            var q=c.createStatement();var d=pg.createStatement()){
            c.setAutoCommit(false);pg.setAutoCommit(false);
            String phase=a[6];
            if(phase.equals("init"))q.execute("CREATE SCHEMA fdsample");
            q.execute("SET search_path TO fdsample");
            if(phase.equals("init")){
                q.execute("CREATE TABLE fd_origin("+a[4]+")");
                q.execute("INSERT INTO fd_origin VALUES(1,"+a[5]+")");c.commit();
                d.execute("CREATE TABLE fd_dest("+a[4].replace("nvarchar2","varchar").replace("clob","text")+")");
                pg.commit();
            }
            var from=shape(c,src,"PG","fd_origin");
            var to=shape(pg,dst,"PG","fd_dest");
            var image=src.plan("LOGICAL_REPLICATION",NativeRows.Mode.BOTH,from,to,dst,from.root().children(),false);
            assert image.grade()==Grade.LOSSLESS;
            reject("NOT_EXACT",()->src.plan("LOGICAL_REPLICATION",NativeRows.Mode.BOTH,from,to,dst,from.root().children(),true));
            for(var change:Map.of("driverType","text","modifiers","7,0","nullable","0").entrySet()){
                var root=to.root();
                var fields=new ArrayList<>(root.children());
                var col=fields.get(2);
                var params=new TreeMap<>(col.parameters());
                assert !change.getValue().equals(params.put(change.getKey(),change.getValue()));
                fields.set(2,new Descriptor(col.shape(),col.name(),col.nativeDefinition(),col.logicalType(),params,col.children(),col.encoding()));
                var drift=new Description(1,to.scope(),new Descriptor(root.shape(),root.name(),root.nativeDefinition(),
                    root.logicalType(),root.parameters(),fields,root.encoding()));
                reject("DEFINITION_v",()->src.plan("LOGICAL_REPLICATION",NativeRows.Mode.BOTH,from,drift,dst,from.root().children(),false));
            }
            System.out.println("PASS strict, driver type, narrowing and nullability drift refused");
            if(phase.equals("verify")){
                assert raw(c,"fd_origin").isEmpty() && raw(pg,"fd_dest").isEmpty();
                System.out.println("PASS final empty source and destination");
                return;
            }
            if(phase.equals("init")){
                apply(pg,image,to,"fd_dest",null,row(c,image,"fd_origin",1));
                System.out.println("PASS initial insert");
                return;
            }
            if(phase.equals("update")){
                var initial=row(c,image,"fd_origin",1);
                try(var r=d.executeQuery("SELECT n,v FROM fd_dest WHERE id=1");var original=q.executeQuery("SELECT n,v FROM fd_origin WHERE id=1")){
                    assert r.next() && original.next() && r.getBigDecimal(1).equals(original.getBigDecimal(1))
                        && r.getString(2).equals(original.getString(2));
                }
                q.execute("UPDATE fd_origin SET n=-0.000001,v=NULL WHERE id=1");c.commit();
                var next=row(c,image,"fd_origin",1);
                apply(pg,image,to,"fd_dest",initial,next);
            }
            try(var r=d.executeQuery("SELECT n,v,length(large_text),encode(rawval,'hex'),a[1],a[2],j->>'k' FROM fd_dest WHERE id=1")){
                assert r.next() && "-0.000001".equals(r.getString(1)) && r.getString(2)==null && r.getInt(3)==70000;
                assert "ff00".equals(r.getString(4)) && "a".equals(r.getString(5)) && r.getString(6)==null && "1".equals(r.getString(7));
            }
            if(phase.equals("update")){
                System.out.println("PASS upgraded update and readback");
                return;
            }
            assert phase.equals("delete");
            var next=row(c,image,"fd_origin",1);
            q.execute("DELETE FROM fd_origin WHERE id=1");c.commit();
            apply(pg,image,to,"fd_dest",next,null);
            System.out.println("PASS cross native image");
        }
    }
}
