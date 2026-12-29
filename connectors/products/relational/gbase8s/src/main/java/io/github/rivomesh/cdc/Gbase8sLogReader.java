package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** syscdcv1 v66, one full-row integer/varchar(40) projection. Replay begins at a transaction start. */
public final class Gbase8sLogReader {
    public static void read(String server,String generation,TableSchema table,SourcePosition saved,
                            Iterable<byte[]> blocks,SourceAdapter.Receiver receiver) throws Exception {
        read(server,generation,table,saved,blocks,receiver,10000,()->{});
    }
    public static void read(String server,String generation,TableSchema table,SourcePosition saved,
                            Iterable<byte[]> blocks,SourceAdapter.Receiver receiver,int maxRows,Runnable overlap) throws Exception {
        if(table.columns.size()!=2 || table.column("id")!=0 || table.column("note")!=1
                || table.columns.get(0).type!=TableSchema.Type.INT64 || table.columns.get(1).type!=TableSchema.Type.STRING)
            throw invalid();
        var out=new LogDelivery("GBASE_8S",server,table.qualifiedName(),generation,table,receiver);
        out.resume(saved==null?out.position("0","0"):saved);
        long baseline=Long.parseLong(out.checkpoint().getPayload().get("commit"));
        long restart=Long.parseLong(out.checkpoint().getPayload().get("restart"));
        boolean metadata=false,active=false,anchored=saved==null;
        int unit=0;
        long previous=0,start=0;
        List<Cell> before=null;
        var rows=new ArrayList<LogDelivery.Row>();
        for(byte[] bytes:blocks) {
            ByteBuffer b=ByteBuffer.wrap(bytes);
            while(b.remaining()>=24 && b.getInt(b.position())!=0) {
                int pos=b.position(),header=b.getInt(),size=b.getInt(),version=b.getInt(),kind=b.getInt();
                long lsn=b.getLong();
                if(version!=66 || header<24 || header>bytes.length-pos || size<0 || size>bytes.length-pos-header) throw invalid();
                var payload=b.slice(pos+header,size);
                b.position(pos+header+size);
                if(kind==201) continue;
                if(kind==200) {
                    if(metadata || !StandardCharsets.UTF_8.decode(payload).toString().equals("id integer, note varchar(40,0)\0")) throw invalid();
                    metadata=true;
                    continue;
                }
                if(!metadata || header<28 || lsn<=previous || (previous==0 && saved!=null && lsn!=restart)) throw invalid();
                previous=lsn;
                int tx=b.getInt(pos+24);
                if(kind==1) {
                    if(active || size!=0) throw invalid();
                    active=true;
                    unit=tx;
                    start=lsn;
                    continue;
                }
                if(!active || tx!=unit || (before!=null && kind!=43)) throw invalid();
                if(kind==2 || kind==3) {
                    if(size!=0) throw invalid();
                    if(!anchored && (kind!=2 || lsn!=baseline)) throw invalid();
                    if(!anchored) overlap.run();
                    anchored=true;
                    if(kind==2 && lsn>baseline) out.publish(Long.toString(start),Long.toString(lsn),rows);
                    rows.clear();
                    active=false;
                    continue;
                }
                if(size<6 || size>46 || rows.size()>=Math.min(maxRows,10000)) throw invalid();
                int id=payload.getInt();
                if(payload.getShort()!=payload.remaining()) throw invalid();
                var image=List.of(Cell.value(Integer.toString(id)),Cell.value(StandardCharsets.UTF_8.newDecoder().decode(payload).toString()));
                switch(kind) {
                    case 40 -> rows.add(new LogDelivery.Row(Change.Operation.INSERT,null,image));
                    case 41 -> rows.add(new LogDelivery.Row(Change.Operation.DELETE,image,null));
                    case 42 -> before=image;
                    case 43 -> {
                        if(before==null) throw invalid();
                        rows.add(new LogDelivery.Row(Change.Operation.UPDATE,before,image));
                        before=null;
                    }
                    default -> throw invalid();
                }
            }
            while(b.hasRemaining()) if(b.get()!=0) throw invalid();
        }
        if(active || !metadata || !anchored) throw invalid();
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("GBASE8S_FRAME_OR_GAP");}
}
