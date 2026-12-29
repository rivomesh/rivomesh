package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.util.*;

/** One bounded db2ReadLog range. The SDK supplies next LRI and a schema-decoded image, never infer either. */
public final class Db2LogReader {
    public record Lri(long high,long low) implements Comparable<Lri> {
        public static Lri parse(String text) {
            if (!text.matches("(0|[1-9][0-9]*)/(0|[1-9][0-9]*)")) throw new IllegalArgumentException("DB2_LRI");
            String[] parts=text.split("/");
            return new Lri(Long.parseUnsignedLong(parts[0]),Long.parseUnsignedLong(parts[1]));
        }
        public int compareTo(Lri other) {
            int n=Long.compareUnsigned(high,other.high);
            return n!=0?n:Long.compareUnsigned(low,other.low);
        }
        public String toString(){return Long.toUnsignedString(high)+"/"+Long.toUnsignedString(low);}
    }
    public record Frame(String header,Lri next,LogDelivery.Row image) {}

    public static void read(String database,String chain,TableSchema table,SourcePosition saved,
                            Lri oldest,Lri head,Iterable<Frame> frames,SourceAdapter.Receiver receiver) throws Exception {
        new Session(database,chain,table,saved,oldest,head,receiver).accept(head,frames);
    }

    /** Keep pending transactions across SDK buffers. Discard after any decoding or receiver error. */
    static final class Session {
        private final LogDelivery out;
        private final InterleavedLog<Lri,Lri,LogDelivery.Row> log;
        private Lri next;
        private final Set<String> compensating=new HashSet<>();

        Session(String database,String chain,TableSchema table,SourcePosition saved,
                Lri oldest,Lri head,SourceAdapter.Receiver receiver) {
            out=new LogDelivery("IBM_DB2",database,chain,chain,table,receiver);
            out.resume(saved==null?out.position(oldest.toString(),oldest.toString()):saved);
            var cursor=out.checkpoint().getPayload();
            var start=new InterleavedLog.Checkpoint<>(out.origin(),Lri.parse(cursor.get("restart")),Lri.parse(cursor.get("commit")));
            if (start.committed().compareTo(head)>0) throw new IllegalStateException("DB2_FUTURE");
            log=new InterleavedLog<Lri,Lri,LogDelivery.Row>(out.origin(),start,oldest,head,10000);
            next=start.restart();
        }

        void accept(Lri head,Iterable<Frame> frames) throws Exception {
            for (Frame f:frames) {
                String[] p=f.header.split(" ",-1);
                if (p.length!=4 || !p[1].matches("[a-f0-9]{12}") || !Lri.parse(p[0]).equals(next)
                        || f.next.compareTo(head)>0) throw new IllegalArgumentException("DB2_RANGE");
                String kind=p[2]+" "+p[3];
                // LUW can emit compensation before the final abort. Never publish
                // a partial rollback as a commit, even across SDK pages.
                if (kind.equals("0043 0")) {
                    if (f.image!=null) throw new IllegalArgumentException("DB2_COMPENSATION_IMAGE");
                    log.pendingRecord(out.origin(),next,f.next,p[1]);
                    compensating.add(p[1]);
                } else if (compensating.contains(p[1]) && !kind.equals("0041 0")) {
                    throw new IllegalArgumentException("DB2_PARTIAL_ROLLBACK_UNSUPPORTED");
                } else if (kind.equals("0084 0") || kind.equals("0041 0")) {
                    if (f.image!=null) throw new IllegalArgumentException("DB2_END_IMAGE");
                    if (kind.equals("0041 0")) {
                        compensating.remove(p[1]);
                        log.rollback(out.origin(),next,f.next,p[1]);
                    }
                    else {
                        var commit=log.commit(out.origin(),next,f.next,p[1],next);
                        if (commit.isPresent()) out.publish(commit.get().position().restart().toString(),
                                next.toString(),commit.get().rows());
                    }
                } else {
                    var operation=switch(kind) {
                        case "004e 162","004e 165" -> Change.Operation.INSERT;
                        case "004e 163" -> Change.Operation.UPDATE;
                        case "004e 161","004e 164" -> Change.Operation.DELETE;
                        default -> throw new IllegalArgumentException("DB2_UNKNOWN_RECORD");
                    };
                    if (f.image==null || operation!=f.image.operation()) throw new IllegalArgumentException("DB2_IMAGE");
                    log.row(out.origin(),next,f.next,p[1],f.image);
                }
                next=f.next;
            }
            if (!next.equals(head)) throw new IllegalStateException("DB2_SHORT_RANGE");
        }
    }
}
