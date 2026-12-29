import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.Db2LogReader.*;
import io.github.rivomesh.api.SourcePosition;
import java.nio.file.*;
import java.sql.*;
import java.util.*;

class NativeDelivery {
    static TableSchema table=new TableSchema();
    static {
        table.id="events";
        table.database="test.grid";
        table.name="events";
        table.columns.add(TableSchema.Column.messageField("id",TableSchema.Type.INT64,false));
        table.columns.add(TableSchema.Column.messageField("note",TableSchema.Type.STRING,false));
        table.primaryKey.add("id");
    }
    interface Trial { void run() throws Exception; }
    static void reject(Trial trial) throws Exception {
        try { trial.run(); } catch(IllegalArgumentException|IllegalStateException ok) {return;}
        throw new AssertionError("accepted invalid input");
    }
    interface Feed {void read(SourcePosition position, SourceAdapter.Receiver receiver) throws Exception;}
    static void verify(Feed first,Feed replay,String... states) throws Exception {
        var txs=new ArrayList<SourceTransaction>();
        first.read(null,txs::add);
        if(txs.size()!=states.length) throw new AssertionError("count");
        try(var c=DriverManager.getConnection("jdbc:h2:mem:mirror");var q=c.createStatement()){
            q.execute("create table events(id int primary key,note varchar(40))");
            q.execute("create table receipt(id varchar primary key,cursor_json varchar)");
            c.setAutoCommit(false);
            int[] index={0};
            SourceAdapter.Receiver apply=tx->{
                if(!Codec.encode(txs.get(index[0])).equals(Codec.encode(tx))) throw new AssertionError("replay");
                for(var change:tx.changes) {
                    if(change.before!=null) try(var p=c.prepareStatement("delete from events where id=? and note=?")){
                        p.setString(1,change.before.get(0).value);
                        p.setString(2,change.before.get(1).value);
                        if(p.executeUpdate()!=1) throw new AssertionError("before");
                    }
                    if(change.after!=null) try(var p=c.prepareStatement("insert into events values(?,?)")){
                        p.setString(1,change.after.get(0).value);
                        p.setString(2,change.after.get(1).value);
                        p.executeUpdate();
                    }
                }
                try(var p=c.prepareStatement("insert into receipt values(?,?)")){
                    p.setString(1,tx.id);
                    p.setString(2,Codec.encode(tx.position));
                    p.executeUpdate();
                }
                if(index[0]==1 && !retry) {c.rollback();throw new IllegalStateException("cut");}
                c.commit();
                var actual=new StringJoiner(",");
                try(var r=q.executeQuery("select id,note from events order by id")){
                    while(r.next())actual.add(r.getInt(1)+":"+r.getString(2));
                }
                if(!states[index[0]++].equals(actual.toString()))throw new AssertionError(actual);
            };
            reject(()->first.read(null,apply));
            try(var r=q.executeQuery("select cursor_json from receipt")){
                if(!r.next())throw new AssertionError();
                var saved=Codec.decode(r.getString(1),SourcePosition.class);
                if(r.next())throw new AssertionError();
                retry=true;
                replay.read(saved,apply);
                reject(()->replay.read(new SourcePosition(1,saved.getSourceType(),"foreign",saved.getPayload()),apply));
            }
            if(index[0]!=states.length)throw new AssertionError("lost");
        }
    }
    static boolean retry;
    static List<byte[]> blocks(Path path,String prefix)throws Exception{
        var blocks=new ArrayList<byte[]>();
        for(int i=0;Files.exists(path.resolve(prefix+i));i++)blocks.add(Files.readAllBytes(path.resolve(prefix+i)));
        return blocks;
    }
    static void gbase(Path path)throws Exception{
        table.database="fixture";table.schema="gbasedbt";
        var first=blocks(path,"blob0-");
        var second=blocks(path,"blob1-");
        Feed read=(p,r)->Gbase8sLogReader.read("server","1",table,p,first,r);
        verify(read,(p,r)->Gbase8sLogReader.read("server","1",table,p,second,r),"17:before17","17:after_17","");
        first.getFirst()[11]=65;
        reject(()->read.read(null,t->{throw new AssertionError();}));
        System.out.println("PASS GBase v66 receiver restart and mirror");
    }
    static void ocean(Path path)throws Exception{
        var first=Files.readAllLines(path.resolve("initial"));
        var second=Files.readAllLines(path.resolve("resumed"));
        long tenant=Long.parseLong(first.getFirst().split(" ")[2]);
        Feed read=(p,r)->OceanBaseCdcReader.read("ce",tenant,"1",table,p,0,first,r);
        verify(read,(p,r)->OceanBaseCdcReader.read("ce",tenant,"1",table,p,0,second,r),"1:first,15:second","1:changed","1:changed,5:end");
        var txs=new ArrayList<SourceTransaction>();
        read.read(null,txs::add);
        reject(()->OceanBaseCdcReader.read("ce",tenant,"1",table,txs.getFirst().position,0,second.subList(4,second.size()),t->{throw new AssertionError();}));
        first.set(1,first.get(1).replaceFirst(" "+tenant+" "," "+(tenant+1)+" "));
        reject(()->read.read(null,t->{throw new AssertionError();}));
        System.out.println("PASS OceanBase receiver tenant rejection and mirror");
    }
    static void db2(Path capture)throws Exception{
        var a=List.of(Cell.value("1"),Cell.value("a"));
        var b=List.of(Cell.value("1"),Cell.value("b"));
        var ins=new LogDelivery.Row(Change.Operation.INSERT,null,a);
        var upd=new LogDelivery.Row(Change.Operation.UPDATE,a,b);
        var del=new LogDelivery.Row(Change.Operation.DELETE,b,null);
        var frames=new ArrayList<>(List.of(
            new Frame("7/9223372036854775807 00000000000a 004e 165",Lri.parse("7/9223372036854775821"),ins),
            new Frame("7/9223372036854775821 00000000000a 0084 0",Lri.parse("8/0"),null),
            new Frame("8/0 00000000000b 004e 163",Lri.parse("8/17"),upd),
            new Frame("8/17 00000000000b 0041 0",Lri.parse("8/19"),null),
            new Frame("8/19 00000000000c 004e 163",Lri.parse("8/23"),upd),
            new Frame("8/23 00000000000c 004e 161",Lri.parse("8/29"),del),
            new Frame("8/29 00000000000c 0084 0",Lri.parse("8/30"),null)));
        if(capture!=null){
            var headers=Files.readAllLines(capture.resolve("headers"));
            if(headers.size()!=frames.size())throw new AssertionError("SDK count");
            for(int i=0;i<frames.size();i++){
                var model=frames.get(i);
                if(!model.header().equals(headers.get(i))) throw new AssertionError("SDK header");
                frames.set(i,new Frame(headers.get(i),model.next(),model.image()));
            }
        }
        var oldest=Lri.parse("7/9223372036854775807");
        var head=Lri.parse("8/30");
        Feed read=(p,r)->Db2LogReader.read("db","chain",table,p,oldest,head,p==null?frames:frames.subList(2,frames.size()),r);
        verify(read,read,"1:a","");
        var txs=new ArrayList<SourceTransaction>();
        read.read(null,txs::add);
        var saved=txs.getFirst().position;
        reject(()->Db2LogReader.read("db","chain",table,saved,Lri.parse("8/17"),head,List.of(),txs::add));
        reject(()->Db2LogReader.read("db","new",table,saved,oldest,head,frames.subList(2,7),txs::add));
        frames.remove(3);
        reject(()->read.read(saved,txs::add));
        System.out.println("PASS simulated Db2 LRI rollback delete chain gap and mirror");
    }
    public static void main(String[] args)throws Exception{
        switch(args[0]){
            case "db2" -> db2(null);
            case "db2sdk" -> db2(Path.of(args[1]));
            case "ocean" -> ocean(Path.of(args[1]));
            case "gbase" -> gbase(Path.of(args[1]));
            default -> throw new IllegalArgumentException();
        }
    }
}
