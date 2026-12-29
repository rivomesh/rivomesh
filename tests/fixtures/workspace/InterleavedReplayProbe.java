import io.github.rivomesh.cdc.PartitionCommitBuffer;
import io.github.rivomesh.cdc.PartitionCommitBuffer.Event;
import io.github.rivomesh.cdc.InterleavedLog;
import java.util.*;

/** Normalized synthetic records through the packaged assembler, without vendor clients. */
public final class InterleavedReplayProbe {
    record Order(long scn, int tie) implements Comparable<Order> {
        public int compareTo(Order other) {
            int cmp=Long.compare(scn,other.scn);
            return cmp!=0?cmp:Integer.compare(tie,other.tie);
        }
    }
    record Row(int partition,String operation) {}
    static void reject(Runnable action){
        try { action.run(); throw new AssertionError("invalid boundary accepted"); }
        catch(IllegalArgumentException|IllegalStateException expected) {}
    }
    static void replay(String origin){
        var baseline=new InterleavedLog.Checkpoint<>(origin,10,new Order(100,0));
        var log=new InterleavedLog<Integer,Order,Row>(origin,baseline,10,90,6);
        var order=new Order(110,1);
        var left=new Row(2,"UPDATE");
        var right=new Row(1,"DELETE");
        log.row(origin,10,17,"long",left);
        log.row(origin,17,18,"short",new Row(1,"INSERT"));
        var first=log.commit(origin,18,30,"short",order).orElseThrow();
        if(first.position().restart()!=10)throw new AssertionError("lost unfinished transaction");
        reject(()->new InterleavedLog<>(origin,first.position(),17,90,6));
        reject(()->new InterleavedLog<>(origin+"-changed",first.position(),10,90,6));
        for(int retry=0;retry<2;retry++){
            var resumed=new InterleavedLog<Integer,Order,Row>(origin,first.position(),10,90,6);
            resumed.row(origin,10,17,"long",left);
            resumed.row(origin,17,18,"short",new Row(1,"INSERT"));
            if(resumed.commit(origin,18,30,"short",order).isPresent())throw new AssertionError("duplicate commit");
            resumed.savepoint(origin,30,31,"long","before");
            resumed.row(origin,31,41,"long",new Row(2,"undone"));
            resumed.row(origin,41,46,"abort",new Row(1,"undone"));
            resumed.rollbackTo(origin,46,52,"long","before");
            resumed.rollback(origin,52,69,"abort");
            resumed.row(origin,69,75,"long",right);
            var result=resumed.commit(origin,75,90,"long",new Order(110,2)).orElseThrow();
            if(!result.rows().equals(List.of(left,right))||result.position().restart()!=90)
                throw new AssertionError("incomplete transaction or incorrect restart");
            reject(()->resumed.row(origin,91,93,"bad",left));
        }
        reject(()->log.row(origin+"-changed",30,40,"long",right));
        System.out.println("PASS packaged replay "+origin);
    }
    // Coordinates deliberately cross the signed boundary and do not have a fixed stride.
    record Cursor(long high,long low) implements Comparable<Cursor>{
        public int compareTo(Cursor other){
            int c=Long.compareUnsigned(high,other.high);
            return c!=0?c:Long.compareUnsigned(low,other.low);
        }
    }
    static void logChain(){
        String source="db2/dbA/chain7";
        var a=new Cursor(7,Long.MAX_VALUE);
        var b=new Cursor(7,Long.MIN_VALUE+13);
        var c=new Cursor(8,0);
        var d=new Cursor(8,41);
        var e=new Cursor(8,290);
        var start=new InterleavedLog.Checkpoint<>(source,a,a);
        var log=new InterleavedLog<Cursor,Cursor,String>(source,start,a,e,8);
        log.row(source,a,b,"unit1","delete");
        log.row(source,b,c,"unit2","update");
        var saved=log.commit(source,c,d,"unit2",c).orElseThrow().position();
        reject(()->new InterleavedLog<>("db2/dbA/chain8",saved,a,e,8));
        reject(()->new InterleavedLog<>(source,saved,b,e,8));
        var resumed=new InterleavedLog<Cursor,Cursor,String>(source,saved,a,e,8);
        resumed.row(source,a,b,"unit1","delete");
        resumed.row(source,b,c,"unit2","update");
        if(resumed.commit(source,c,d,"unit2",c).isPresent()) throw new AssertionError("duplicate update");
        resumed.rollback(source,d,e,"unit1");
        if(!resumed.checkpoint().equals(new InterleavedLog.Checkpoint<>(source,e,c)))
            throw new AssertionError("rollback or next position");
        System.out.println("PASS simulated unsigned log chain");
    }
    static void shardRestart(){
        var batch=List.of(new Event<>(101L,"update"),new Event<>(110L,"delete"));
        var log=new PartitionCommitBuffer<String>(100,new long[]{5,9},4,10);
        log.accept(0,5,batch);
        log.accept(0,6,List.of(Event.resolved(120)));
        if(log.poll()!=null) throw new AssertionError("unresolved shard");
        log.accept(1,9,List.of(new Event<>(101L,"insert"),Event.resolved(110)));
        var first=log.poll();
        if(!first.rows().equals(List.of("update","insert")) ||
            !Arrays.equals(first.resume(),new long[]{5,10}) || log.poll()!=null)
            throw new AssertionError("split commit or lost pending delete");
        // Lose the acknowledgement and restart twice from the same durable checkpoint.
        for(int attempt=0;attempt<2;attempt++){
            var retry=new PartitionCommitBuffer<String>(first.position(),first.resume(),4,10);
            retry.accept(0,5,batch);
            retry.accept(0,6,List.of(Event.resolved(120)));
            retry.accept(1,10,List.of(Event.resolved(120)));
            var last=retry.poll();
            if(!last.rows().equals(List.of("delete")) || retry.poll()!=null ||
                !Arrays.equals(last.resume(),new long[]{7,11})) throw new AssertionError("replay");
            reject(()->retry.accept(1,12,List.of(Event.resolved(130))));
        }
        System.out.println("PASS simulated shard restart");
    }
    public static void main(String[] args){
        replay("oceanbase/cluster/tenant");
        logChain();
        shardRestart();
        replay("db2/database/chain");
    }
}
