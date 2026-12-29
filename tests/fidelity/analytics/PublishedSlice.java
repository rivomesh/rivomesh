import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import io.github.rivomesh.fidelity.AnalyticalRows.*;
import java.sql.*;
import java.util.*;
import java.time.*;
import java.time.format.DateTimeFormatter;

/** Isolated compatibility fixtures. H2 ARRAY, JSON, ROW, VARBINARY and exact numeric types.
 * An independent read query projects the persisted columns, not the source journal. */
class PublishedSlice extends BusinessViews {
    static final ObjectMapper json=new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    static final DateTimeFormatter fmt=DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    static String schema(String p){
        if(p.equals("CLOUDBERRY"))return "(id integer primary key, txt varchar(8), amount numeric(12,2))";
        if(p.equals("GREENPLUM"))return "(id integer primary key, amount numeric(12,2), items integer array)";
        if(p.equals("CLICKHOUSE"))return "(id numeric(20) not null, ts timestamp(6), txt varchar, items integer array, tags json, pairval json, code varchar)";
        String base="(id numeric(39,0) not null, amount decimal(12,2),";
        return base+switch(p){
            case "GBASE_8A" -> "fixed char(8), rawval varbinary(8), ts timestamp(6))";
            case "STARROCKS" -> "items integer array, payload json)";
            case "DORIS","HIVE" -> "items integer array, tags json, rec row(n integer,s varchar)"
                    +(p.equals("HIVE")?",part varchar not null":"")+")";
            default -> throw new AssertionError(p);
        };
    }
    static void write(Connection db,String table,String p,String encoded)throws Exception{
        var r=json.readTree(encoded);
        boolean hasRecord=p.equals("DORIS")||p.equals("HIVE");
        String params=hasRecord && !r.get(4).isNull()?"?,?,?,?,ROW(?,?)"+(p.equals("HIVE")?",?":""):
                String.join(",",Collections.nCopies(r.size(),"?"));
        try(var st=db.prepareStatement("INSERT INTO "+table+" VALUES("+params+")")){
            st.setBigDecimal(1,r.get(0).decimalValue());
            if(p.equals("CLOUDBERRY")){
                st.setString(2,r.get(1).textValue());
                st.setBigDecimal(3,r.get(2).isNull()?null:r.get(2).decimalValue());
            }else if(p.equals("CLICKHOUSE")){
                st.setObject(2,LocalDateTime.parse(r.get(1).textValue(),fmt));
                st.setString(3,r.get(2).textValue());
                st.setArray(4,db.createArrayOf("integer",json.treeToValue(r.get(3),Integer[].class)));
                for(int i=5;i<=6;i++)st.setBytes(i,json.writeValueAsBytes(r.get(i-1)));
                st.setString(7,r.get(6).textValue());
            }else{
                if(r.get(1).isNull())st.setNull(2,Types.DECIMAL);else st.setBigDecimal(2,r.get(1).decimalValue());
                if(p.equals("GBASE_8A")){
                    st.setString(3,r.get(2).textValue());
                    st.setBytes(4,r.get(3).binaryValue());
                    st.setObject(5,r.get(4).isNull()?null:LocalDateTime.parse(r.get(4).textValue(),fmt));
                }else{
                    st.setArray(3,r.get(2).isNull()?null:db.createArrayOf("integer",json.treeToValue(r.get(2),Integer[].class)));
                    if(!p.equals("GREENPLUM"))st.setBytes(4,r.get(3).isNull()?null:json.writeValueAsBytes(r.get(3)));
                    int i=5;
                    if(hasRecord){
                        if(r.get(4).isNull())st.setObject(i++,null);
                        else{
                            st.setInt(i++,r.get(4).get("n").intValue());
                            st.setString(i++,r.get(4).get("s").textValue());
                        }
                    }
                    if(p.equals("HIVE"))st.setString(i,r.get(5).textValue());
                }
            }
            assert st.executeUpdate()==1;
        }
    }
    static List<String> read(Connection db,String table,String p)throws Exception{
        var result=new ArrayList<String>();
        try(var q=db.createStatement();var r=q.executeQuery("SELECT * FROM "+table+" ORDER BY id DESC")){
            while(r.next()){
                var a=json.createArrayNode();
                a.add(r.getBigDecimal(1).toBigIntegerExact());
                if(p.equals("CLOUDBERRY")){
                    a.add(r.getString(2));a.add(r.getBigDecimal(3));
                }else if(p.equals("CLICKHOUSE")){
                    a.add(r.getObject(2,LocalDateTime.class).format(fmt));a.add(r.getString(3));
                    var arr=r.getArray(4);a.add((JsonNode)json.valueToTree(arr.getArray()));arr.free();
                    a.add(json.readTree(r.getBytes(5)));a.add(json.readTree(r.getBytes(6)));a.add(r.getString(7));
                }else{
                    a.add(r.getBigDecimal(2));
                    if(p.equals("GBASE_8A")){
                        a.add(r.getString(3));a.add(r.getBytes(4));
                        var time=r.getObject(5,LocalDateTime.class);a.add(time==null?null:time.format(fmt));
                    }else{
                        var items=r.getArray(3);
                        if(items==null)a.addNull();
                        else{a.add((JsonNode)json.valueToTree(items.getArray()));items.free();}
                        if(!p.equals("GREENPLUM")){
                            if(r.getBytes(4)==null)a.addNull();else a.add(json.readTree(r.getBytes(4)));
                            if(!p.equals("STARROCKS")){
                                try(var rec=(ResultSet)r.getObject(5)){
                                    if(rec==null)a.addNull();
                                    else{assert rec.next();a.addObject().put("n",rec.getInt(1)).put("s",rec.getString(2));}
                                }
                            }
                            if(p.equals("HIVE"))a.add(r.getString(6));
                        }
                    }
                }
                result.add(a.toString());
            }
        }
        return result;
    }
    static void run(Connection db,Statement q,Fixture f,String phase)throws Exception{
        String p=f.product(),dest="dest_"+p,src="src_"+p;
        var plan=plan(f);
        var original=f.model().equals("HEAP")?List.of(f.row()):List.of(f.row(),f.row(),f.sparse());
        var changes=List.of(new Change(Operation.INSERT,null,f.sparse()),new Change(Operation.UPDATE,f.row(),f.next()),
                new Change(Operation.DELETE,f.sparse(),null));
        var expected=plan.project(original,changes);
        if(phase.equals("journal")){
            q.execute("CREATE TABLE "+src+schema(p));
            q.execute("CREATE TABLE "+dest+schema(p));
            for(var row:original)write(db,src,p,row);
            db.commit();
            q.execute("DELETE FROM "+src);db.rollback();
            var snapshot=read(db,src,p);
            plan.verify(original,snapshot);
            for(var target:List.of(dest,"fresh_"+p)){
                if(!target.equals(dest))q.execute("CREATE TABLE "+target+schema(p));
                for(String row:snapshot)write(db,target,p,plan.encode(row));
                plan.verify(original,read(db,target,p));
            }
            try(var insert=db.prepareStatement("INSERT INTO journal VALUES(?,1,?,false)")){
                insert.setString(1,p);insert.setString(2,json.writeValueAsString(changes));insert.executeUpdate();
            }
            db.commit();
            return;
        }
        List<String> projected;
        try(var log=q.executeQuery("SELECT seq,frames,acked FROM journal WHERE engine='"+p+"'")){
            assert log.next() && log.getInt(1)==1;
            var frames=List.of(json.readValue(log.getString(2),Change[].class));
            assert log.getBoolean(3)==phase.equals("verify");
            projected=plan.project(read(db,src,p),frames);
            plan.verify(expected,projected);
        }
        if(phase.equals("commit")){
            q.execute("DELETE FROM "+dest);
            for(var row:projected)write(db,dest,p,row);
            plan.verify(expected,read(db,dest,p));
            q.execute("INSERT INTO applied VALUES('"+p+"',1)");
            db.commit();
            return;
        }
        try(var r=q.executeQuery("SELECT seq FROM applied WHERE engine='"+p+"'")){
            assert r.next() && r.getInt(1)==1 && !r.next();
        }
        plan.verify(expected,read(db,dest,p));
        assert q.executeUpdate("UPDATE journal SET acked=true WHERE engine='"+p+"' AND seq=1 AND acked=false")
                ==(phase.equals("resume")?1:0);
        db.commit();
        if(phase.equals("verify")){
            if(p.equals("DORIS")||p.equals("STARROCKS")){
                var merged=read(db,"(SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY amount) AS rn FROM "
                        +dest+") grouped WHERE rn=1",p);
                assert merged.size()==2;
                reject(()->plan.verify(expected,merged));
            }
            System.out.println("PASS SIMULATED "+p+" typed SQL, "+expected.size()+" rows, cursor 1, one receipt");
        }
    }
    public static void main(String[] args)throws Exception{
        try(var db=DriverManager.getConnection("jdbc:h2:file:"+args[0]);var q=db.createStatement()){
            db.setAutoCommit(false);
            if(args[1].equals("journal")){
                q.execute("CREATE TABLE journal(engine varchar primary key,seq integer,frames clob,acked boolean)");
                q.execute("CREATE TABLE applied(engine varchar primary key,seq integer)");
            }
            for(var f:fixtures)run(db,q,f,args[1]);
        }
    }
}
