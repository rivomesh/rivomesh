import com.gbasedbt.jdbc.IfxSmartBlob;
import java.sql.*;

class Gbase8sLogProbe {
    static Connection connect(int port,String db) throws SQLException {
        return DriverManager.getConnection("jdbc:gbasedbt-sqli://127.0.0.1:"+port+"/"+db+
            ":GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y",
            "gbasedbt",System.getenv("USERPASS"));
    }
    static int call(Statement s,String expression) throws SQLException {
        try(var rs=s.executeQuery("execute function "+expression)){
            if(!rs.next()) throw new AssertionError(expression);
            int result=rs.getInt(1);
            if(rs.wasNull() || result<0) throw new AssertionError(expression+" returned "+result);
            return result;
        }
    }
    public static void main(String[] args) throws Exception {
        Class.forName("com.gbasedbt.jdbc.Driver");
        int port=Integer.parseInt(args[0]);
        long[] positions=new long[15];
        for(int pass=0;pass<3;pass++){
            long restart=positions[1];
            try(var c=connect(port,"syscdcv1");var s=c.createStatement();
                var w=connect(port,"fixture");var d=w.createStatement()){
                var blob=new IfxSmartBlob(c);
                int h=call(s,"cdc_opensess('gbase01',0,1,10,1,0)");
                try {
                    call(s,"cdc_startcapture("+h+",0,'fixture:gbasedbt.events','id,note',1)");
                    if(pass==2){
                        try(var rs=s.executeQuery("execute function cdc_activatesess("+h+",1)")){
                            if(!rs.next() || rs.getInt(1)!=-83722) throw new AssertionError("unexpected invalid LSN response");
                        }
                        System.out.println("PASS GBase 8s invalid LSN rejection");
                        continue;
                    }
                    call(s,"cdc_activatesess("+h+","+restart+")");
                    try {
                        if(pass==0){
                            d.executeUpdate("insert into events values(17,'before17')");
                            d.executeUpdate("update events set note='after_17' where id=17");
                            w.setAutoCommit(false);
                            d.executeUpdate("update events set note='rollback' where id=17");
                            w.rollback();
                            w.setAutoCommit(true);
                            d.executeUpdate("delete from events where id=17");
                        }
                        // This driver pads each smart-blob read with zero bytes.
                        int[] types={200,1,40,2,1,42,43,2,1,42,43,3,1,41,2};
                        int index=0,tx=-1;
                        String committed=null, staged=null;
                        int commits=0,aborts=0;
                        long previous=0;
                        for(int i=0;i<10 && index<types.length;i++){
                            var b=java.nio.ByteBuffer.wrap(blob.IfxLoRead(h,65536));
                            if(System.getenv("WS_CAPTURE_DIR")!=null) java.nio.file.Files.write(java.nio.file.Path.of(System.getenv("WS_CAPTURE_DIR"),"blob"+pass+"-"+i),b.array());
                            while(b.remaining()>=24){
                                int start=b.position(),header=b.getInt();
                                if(header==0) break;
                                int size=b.getInt(),version=b.getInt(),type=b.getInt();
                                long lsn=b.getLong();
                                if(header<24 || header>b.limit()-start || size<0 ||
                                    size>b.limit()-start-header || version!=66) throw new AssertionError("frame");
                                b.position(start+header+size);
                                if(type==201) continue;
                                if(index>=types.length || types[index++]!=type) throw new AssertionError("sequence "+type);
                                if(type==200) continue;
                                if(pass==0) positions[index-1]=lsn;
                                else if(lsn!=positions[index-1]) throw new AssertionError("resume position");
                                if(header<28 || lsn<=previous) throw new AssertionError("log position");
                                previous=lsn;
                                int unit=b.getInt(start+24);
                                if(type==1){tx=unit;staged=committed;}
                                if(type==2){committed=staged;commits++;}
                                if(type==3){
                                    if(!"rollback".equals(staged)||!"after_17".equals(committed))
                                        throw new AssertionError("aborted image");
                                    staged=committed;
                                    aborts++;
                                }
                                if(unit!=tx) throw new AssertionError("transaction");
                                if(type>=40){
                                    var row=b.slice(start+header,size);
                                    if(row.getInt()!=17 || row.getShort()!=8 || row.remaining()!=8)
                                        throw new AssertionError("row shape");
                                    var text=java.nio.charset.StandardCharsets.UTF_8.decode(row).toString();
                                    switch(type){
                                        case 40 -> {
                                            if(staged!=null||!"before17".equals(text))throw new AssertionError("insert");
                                            staged=text;
                                        }
                                        case 42,41 -> {
                                            if(!text.equals(staged))throw new AssertionError("stale before image");
                                            if(type==41)staged=null;
                                        }
                                        case 43 -> {
                                            if(!text.equals(aborts==0&&commits==1?"after_17":"rollback"))
                                                throw new AssertionError("update");
                                            staged=text;
                                        }
                                    }
                                }
                            }
                        }
                        if(index!=types.length||committed!=null||aborts!=1||commits!=3) throw new AssertionError("incomplete transaction");
                        if(pass==1)System.out.println("PASS GBase 8s rollback excluded during replay");
                        System.out.println(pass==0 ? "PASS GBase 8s committed row images" : "PASS GBase 8s JDBC reconnect and LSN replay");
                    } finally {call(s,"cdc_deactivatesess("+h+")");}
                } finally {call(s,"cdc_closesess("+h+")");}
            }
        }
    }
}
