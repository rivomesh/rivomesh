package io.github.rivomesh.age;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** A single pgoutput v1 peek. Discard the decoder on malformed or incomplete input. */
final class AgePgOutput {
    record Commit(long end, List<Change> changes) {}
    private final Map<Integer,String> types = new HashMap<>(), labels = new HashMap<>();
    private final String graph, table;
    private final Map<Integer,String> allowed;
    private final int limit;
    private List<Change> pending;
    private long expected, last;
    private int bytes;

    AgePgOutput(String graph, String table, Map<Integer,String> allowed, int limit) {
        this.graph=graph;
        this.table=table;
        this.allowed=Map.copyOf(allowed);
        this.limit=limit;
    }

    private static void require(boolean ok) throws IOException {
        if (!ok) throw new IOException("AGE_LOG_INVALID_OR_UNSUPPORTED");
    }

    private static String text(ByteBuffer b, int n) throws IOException {
        require(n>=0 && n<=262144 && n<=b.remaining());
        var s=StandardCharsets.UTF_8.newDecoder().decode(b.slice(b.position(),n)).toString();
        b.position(b.position()+n);
        return s;
    }

    private static String name(ByteBuffer b) throws IOException {
        int i=b.position();
        while (i<b.limit() && b.get(i)!=0) i++;
        require(i<b.limit() && i-b.position()<=63);
        var s=text(b,i-b.position());
        b.get();
        return s;
    }

    private void relation(ByteBuffer b) throws IOException {
        int oid=b.getInt();
        require(graph.equals(name(b)));
        String label=name(b);
        require(label.equals(allowed.get(oid)) && b.get()=='f');
        int count=b.getShort();
        require(count==2 || count==4);
        String[] names=count==2 ? new String[]{"id","properties"} : new String[]{"id","start_id","end_id","properties"};
        for(int i=0;i<count;i++){
            require(b.get()==1 && names[i].equals(name(b)));
            require((i==count-1?"agtype":"graphid").equals(types.get(b.getInt())));
            require(b.getInt()==-1);
        }
        labels.put(oid,label);
        widths.put(oid,count);
    }

    private final Map<Integer,Integer> widths=new HashMap<>();
    private List<Cell> tuple(ByteBuffer b,int oid,char side) throws IOException {
        require(b.get()==side);
        int n=b.getShort();
        require(widths.containsKey(oid) && n==widths.get(oid));
        String[] row=new String[n];
        for(int i=0;i<n;i++){
            require(b.get()=='t');
            row[i]=text(b,b.getInt());
            if(i<n-1) require(Long.toString(Long.parseLong(row[i])).equals(row[i]));
        }
        String json=row[n-1], label=labels.get(oid);
        require(json.length()<=65536 && Codec.JSON.reader().with(
                com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json).isObject());
        return List.of(Cell.value(row[0]),Cell.value(n==2?"v":"e"),
                Cell.value(label.startsWith("_ag_label_")?"":label),
                Cell.value(n==4?row[1]:null),Cell.value(n==4?row[2]:null),Cell.value(json));
    }

    Optional<Commit> accept(byte[] data) throws IOException {
        require(data.length>0 && data.length<=1048576);
        bytes+=data.length;
        require(bytes<=8388608);
        ByteBuffer b=ByteBuffer.wrap(data);
        int tag=b.get();
        require((tag=='B')==(pending==null));
        switch(tag){
            case 'B' -> {
                expected=b.getLong();
                require(expected>=last && expected>0);
                b.getLong();
                b.getInt();
                pending=new ArrayList<>();
            }
            case 'Y' -> {
                int oid=b.getInt();
                require(name(b).equals("ag_catalog"));
                var type=name(b);
                require(Set.of("graphid","agtype").contains(type));
                types.put(oid,type);
            }
            case 'R' -> relation(b);
            case 'I','U','D' -> {
                require(pending.size()<limit);
                int oid=b.getInt();
                Change change=new Change();
                change.tableId=table;
                change.operation=tag=='I'?Change.Operation.INSERT:tag=='D'?Change.Operation.DELETE:Change.Operation.UPDATE;
                if(tag!='I') change.before=tuple(b,oid,'O');
                if(tag!='D') change.after=tuple(b,oid,'N');
                pending.add(change);
            }
            case 'C' -> {
                require(b.get()==0 && b.getLong()==expected);
                last=b.getLong();
                b.getLong();
                require(last>expected && !b.hasRemaining() && !pending.isEmpty());
                var commit=new Commit(last,List.copyOf(pending));
                pending=null;
                bytes=0;
                return Optional.of(commit);
            }
            default -> throw new IOException("AGE_LOG_MESSAGE_UNSUPPORTED");
        }
        require(!b.hasRemaining());
        return Optional.empty();
    }

    void finish() throws IOException { require(pending==null); }
}
