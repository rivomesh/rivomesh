import java.sql.*;
import java.util.*;

/** Only invoked with a loopback port from a disposable MPP fixture. */
class DistributedSnapshot {
    static Map<Integer,String> image(Connection db) throws SQLException {
        var result=new TreeMap<Integer,String>();
        try(var s=db.createStatement(); var rs=s.executeQuery(
                "SELECT gp_segment_id,count(*),sum(n) FROM rm_visibility GROUP BY gp_segment_id")){
            while(rs.next()) result.put(rs.getInt(1),rs.getLong(2)+"/"+rs.getLong(3));
        }
        return result;
    }
    static void require(boolean ok,String phase){
        if(!ok) throw new AssertionError(phase);
    }
    public static void main(String[] args)throws Exception{
        var url="jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[0])+"/postgres?socketTimeout=20";
        var password=System.getenv().getOrDefault("FIXTURE_PASSWORD",UUID.randomUUID().toString());
        try(var writer=DriverManager.getConnection(url,"gpadmin",password);
            var reader=DriverManager.getConnection(url,"gpadmin",password);
            var s=writer.createStatement()){
            s.execute("CREATE TABLE rm_visibility(id integer primary key,n integer) DISTRIBUTED BY(id)");
            s.execute("INSERT INTO rm_visibility SELECT i,1 FROM generate_series(1,512) AS g(i)");
            reader.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            reader.setAutoCommit(false);
            var baseline=image(reader);
            require(baseline.size()>=2 && baseline.equals(image(writer)),"segment baseline");
            writer.setAutoCommit(false);
            for(boolean commit:new boolean[]{false,true}){
                require(s.executeUpdate("UPDATE rm_visibility SET n=2")==512,"distributed update");
                require(s.executeUpdate("DELETE FROM rm_visibility WHERE id<=256")==256,"distributed delete");
                var changed=image(writer);
                require(changed.keySet().equals(baseline.keySet()),"missing segment");
                for(var segment:changed.keySet()){
                    int before=Integer.parseInt(baseline.get(segment).split("/")[0]);
                    int count=Integer.parseInt(changed.get(segment).split("/")[0]);
                    require(count>0 && count<before && changed.get(segment).equals(count+"/"+(2*count)),"segment delta");
                }
                require(image(reader).equals(baseline),"dirty read");
                if(commit) writer.commit(); else writer.rollback();
                require(image(reader).equals(baseline),"snapshot changed before end");
                reader.commit();
                require(image(reader).equals(commit?changed:baseline),"wrong visibility after transaction");
            }
            System.out.println("PASS distributed repeatable read, rollback and committed deletes across "+baseline.size()+" segments");
        }
    }
}
