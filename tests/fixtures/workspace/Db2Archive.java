import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.util.*;

class Db2Archive {
    static int space, object;
    static CaptureProvider.Context context(String cluster,int limit) {
        var settings=new NativeSnapshotProvider.SourceSettings(null,cluster,null,
                List.of("FIXTURE"),Map.of("FIXTURE",List.of("EVENTS")));
        return new CaptureProvider.Context(settings,"isolated",limit,"fixture");
    }
    static CaptureProvider provider(String data,String pages) {
        return Db2ArchiveSource.provider("primary","fixture","isolated",space,object,Db2Range.schema(),data,pages);
    }
    static JournalBoundSource open(String data,String pages) throws Exception {
        return (JournalBoundSource)provider(data,pages).openCapture(Db2ArchiveSource.ROUTE,context("primary",10));
    }
    static void check(boolean ok) { if(!ok) throw new AssertionError(); }
    public static void main(String[] args) throws Exception {
        space=Integer.parseInt(args[0]);
        object=Integer.parseInt(args[1]);
        String data=Files.readString(Path.of(args[2])), pages=Files.readString(Path.of(args[3]));
        String epoch="host-epoch-2";
        var settings=new JdbcJournal.Settings();
        settings.driver="org.h2.Driver";
        settings.url="jdbc:h2:file:"+args[4]+";WRITE_DELAY=0";
        settings.pipelineId="db2-archive";
        boolean crash=args[5].equals("crash");
        if(crash) {
            var factory=provider(data,pages);
            NativeDelivery.reject(()->factory.openCapture(Db2ArchiveSource.ROUTE,context("other",10)));
            NativeDelivery.reject(()->factory.openCapture(Db2ArchiveSource.ROUTE,context("primary",1)));
            NativeDelivery.reject(()->open(data,pages+pages));
            NativeDelivery.reject(()->open(data,""));
            NativeDelivery.reject(()->open(data.replaceFirst("004e","ffff"),pages));
            NativeDelivery.reject(()->open(data.replaceFirst("(?m)^.* 0041 0 -\\R",""),pages));
        }
        try(var source=open(data,pages); var journal=new JdbcJournal(settings)) {
            var baseline=source.position();
            NativeDelivery.reject(()->source.stream(baseline,tx->{}));
            source.bindGeneration(epoch);
            NativeDelivery.reject(()->source.bindGeneration("other"));
            var table=source.discover().getFirst();
            try(var snapshot=source.snapshot(table)) {
                check(snapshot.baseline().equals(baseline) && snapshot.next(1).isEmpty());
            }
            journal.initialize(Codec.sha256("archive"),epoch,List.of("sink"));
            var lease=journal.claim(args[5],crash?2000:30000);
            if(crash) {
                journal.baseline(lease,baseline);
                journal.saveSchema(lease,table);
            }
            var saved=journal.captured();
            source.validateFailover(saved,List.of(baseline));
            var replacement=Db2ArchiveSource.provider("primary","fixture","other",space,object,
                    Db2Range.schema(),data,pages);
            try(var changed=replacement.openCapture(Db2ArchiveSource.ROUTE,context("primary",10))) {
                NativeDelivery.reject(()->changed.validateFailover(saved,List.of()));
            }
            if(data.startsWith("RANGE\n7/0 ")) {
                var edited=data.replaceFirst("0a000000\n","0b000000\n");
                check(!edited.equals(data));
                try(var changed=open(edited,pages)) {
                    NativeDelivery.reject(()->changed.validateFailover(saved,List.of()));
                }
                NativeDelivery.reject(()->open(data,"7/0 7/2 2\n7/3 7/7 5\n"));
                NativeDelivery.reject(()->open(data,"7/0 7/2 2\n7/1 7/7 5\n"));
                NativeDelivery.reject(()->open(data.replaceFirst("(?m)^7/6 .*\n7/7","7/6"),"7/0 7/6 6\n"));
            }
            var forged=new SourcePosition(1,"IBM_DB2",saved.getSourceId(),Map.of("commit","9/0","restart","9/0"));
            NativeDelivery.reject(()->source.validateFailover(forged,List.of()));
            int[] calls={0};
            try(var stream=source.stream(saved,tx->{
                check(tx.streamGeneration.equals(epoch));
                check(!source.includes(saved,tx.id) && source.includes(tx.position,tx.id));
                check(source.covers(tx.position,saved) && !source.covers(saved,tx.position));
                calls[0]++;
                long seq=journal.append(lease,tx);
                if(crash && seq==1) Runtime.getRuntime().halt(81);
                check(seq==2);
            })) {
                stream.check();
                stream.check();
            }
            check(!crash && calls[0]==(args[5].equals("resume")?1:0));
            var log=journal.read("sink",10);
            check(log.size()==2 && log.getFirst().transaction.changes.size()==1);
            var last=log.getLast().transaction;
            check(last.position.equals(journal.captured()) && last.changes.size()==2);
            check(last.changes.getFirst().after.get(1).value.equals("-20"));
            check(last.changes.getLast().operation==Change.Operation.DELETE);
            journal.release(lease);
            System.out.println("PASS "+args[5]+" journal=2 new="+calls[0]+" host generation, bound route and exact resume");
        }
    }
}
