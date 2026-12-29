import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.Db2LogReader.Lri;
import java.nio.file.*;
import java.util.*;

class Db2Pages {
    static List<String> records = new ArrayList<>();
    static Lri at(int i) { return new Lri(7,i); }
    static Db2LogRange page(int i,int end,String chain) throws Exception {
        return new Db2LogRange("fixture",chain,3,7,Db2Range.schema(),at(i),at(end),end-i,records.subList(i,end));
    }
    static Db2LogRange page(int i,int end) throws Exception { return page(i,end,"chain"); }
    static void check(boolean ok) { if(!ok) throw new AssertionError(); }

    static void boundaries() throws Exception {
        var all=new ArrayList<SourceTransaction>();
        page(0,7).read(null,all::add);
        check(all.size()==2 && all.get(0).changes.size()==1 && all.get(1).changes.size()==2);
        for(int mask=0;mask<64;mask++) {
            var pages=new ArrayDeque<Db2LogRange>();
            int start=0;
            for(int i=1;i<=7;i++) if(i==7 || (mask & (1<<(i-1)))!=0) {
                pages.add(page(start,i));
                start=i;
            }
            var seen=new ArrayList<SourceTransaction>();
            try(var stream=pages.remove().stream(null,at(7),lri->pages.remove(),seen::add)) {
                do { stream.check(); } while(!pages.isEmpty());
                check(Codec.encode(all).equals(Codec.encode(seen)));
            }
        }
        var first=page(0,3);
        var renamed=Db2Range.schema();
        renamed.name="REPLACEMENT";
        var changed=new Db2LogRange("fixture","chain",3,7,renamed,at(3),at(4),1,records.subList(3,4));
        NativeDelivery.reject(()->first.stream(all.getFirst().position,at(3),lri->changed,all::add));
        for(var bad:List.of(changed,page(2,4),page(4,5),page(3,4,"replacement"),page(3,3))) {
            try(var stream=first.stream(null,at(7),lri->bad,tx->{throw new AssertionError();})) {
                stream.check();
                NativeDelivery.reject(stream::check);
                NativeDelivery.reject(stream::check);
            }
        }
        try(var stream=first.stream(null,at(7),lri->page(3,7),tx->{throw new IllegalStateException("lost");})) {
            stream.check();
            try { stream.check(); throw new AssertionError(); }
            catch(IllegalStateException e) { check("lost".equals(e.getMessage())); }
            NativeDelivery.reject(stream::check);
        }
        var live=new ArrayList<SourceTransaction>();
        try(var stream=first.stream(null,at(3),lri->page(3,7),live::add)) {
            stream.check();
            check(live.isEmpty());
            stream.check();
            check(Codec.encode(live).equals(Codec.encode(all)));
        }
        var idle=page(7,7).stream(all.getLast().position,at(7),lri->page(7,7),
                tx->{throw new AssertionError();});
        idle.check();
        idle.check();
        idle.close();
        NativeDelivery.reject(idle::check);
        System.out.println("PASS 64 partitions, idle, close, schema, future cursor, growing head, gap, overlap, chain, stalled page, receiver failure");
    }

    public static void main(String[] args) throws Exception {
        var lines=Files.readAllLines(Path.of(args[0]));
        // Two units still pending at the first commit. Replay starts before that commit.
        for(int i:new int[]{0,2,4,1,3,5,6})
            records.add(at(records.size())+" "+lines.get(i+1).split(" ",2)[1]);
        if(args[2].equals("boundaries")) { boundaries(); return; }
        var settings=new JdbcJournal.Settings();
        settings.driver="org.h2.Driver";
        settings.url="jdbc:h2:file:"+args[1]+";WRITE_DELAY=0";
        settings.pipelineId="db2-pages";
        boolean crash=args[2].equals("crash");
        try(var journal=new JdbcJournal(settings)) {
            journal.initialize(Codec.sha256("fixture"),page(0,1).streamGeneration(),List.of("target"));
            var lease=journal.claim(args[2],crash?2000:30000);
            if(crash) {
                journal.baseline(lease,page(0,1).baseline());
                journal.saveSchema(lease,Db2Range.schema());
            }
            var saved=journal.captured();
            int start=switch(args[2]) { case "crash" -> 0; case "resume" -> 1; default -> 7; };
            check(saved.getPayload().get("restart").equals(at(start).toString()));
            int[] count={0};
            try(var stream=page(start,Math.min(start+1,7)).stream(saved,at(7),
                    lri->page((int)lri.low(),(int)lri.low()+1),tx->{
                count[0]++;
                long seq=journal.append(lease,tx);
                if(crash && seq==1) Runtime.getRuntime().halt(81);
                check(seq==2);
            })) {
                for(int i=start;i<7 || i==start;i++) stream.check();
            }
            check(!crash && count[0]==(start==1?1:0));
            var rows=journal.read("target",10);
            var reference=new ArrayList<SourceTransaction>();
            page(0,7).read(null,reference::add);
            check(rows.size()==2 && journal.captured().equals(reference.getLast().position));
            for(int i=0;i<2;i++) {
                check(rows.get(i).sequence==i+1);
                check(Codec.encode(rows.get(i).transaction).equals(Codec.encode(reference.get(i))));
            }
            journal.release(lease);
            System.out.println("PASS "+args[2]+" from "+at(start)+" journal=2 delivered="+count[0]);
        }
    }
}
