package io.github.rivomesh.cdc;

import java.util.*;

/**
 * Merge already committed row images from dense, independently replayable partitions.
 * A timestamp must identify a unique commit. Providers with tied commit positions
 * must supply a stronger ordering before using this buffer. Discard on any failure.
 */
public final class PartitionCommitBuffer<T> {
    public record Event<T>(long position,T image) {
        public Event { if(position<=0)throw new IllegalArgumentException("INVALID_COMMIT_POSITION"); }
        public static <T> Event<T> resolved(long position){return new Event<>(position,null);}
    }
    public record Batch<T>(long position,long[] resume,List<T> rows){}
    private record Row<T>(int partition,long offset,int ordinal,T image){}
    private final long[] next,resolved;
    private final List<TreeMap<Long,Integer>> references=new ArrayList<>();
    private final TreeMap<Long,List<Row<T>>> pending=new TreeMap<>();
    private final int transactionLimit,bufferLimit;
    private int count;
    private long delivered;

    public PartitionCommitBuffer(long baseline,long[] offsets,int transactionLimit,int bufferLimit){
        if(baseline<0||offsets.length==0||transactionLimit<1||bufferLimit<1||Arrays.stream(offsets).anyMatch(n->n<0))
            throw new IllegalArgumentException("INVALID_PARTITION_BASELINE");
        delivered=baseline;
        next=offsets.clone();
        resolved=new long[next.length];
        this.transactionLimit=transactionLimit;
        this.bufferLimit=bufferLimit;
        for(int i=0;i<next.length;i++)references.add(new TreeMap<>());
    }

    public void accept(int partition,long offset,List<Event<T>> events){
        if(partition<0||partition>=next.length||next[partition]!=offset||events.isEmpty())
            throw new IllegalStateException("PARTITION_OFFSET_GAP");
        next[partition]=Math.incrementExact(offset);
        int ordinal=0;
        for(var event:events){
            long position=event.position();
            if(position<resolved[partition])throw new IllegalStateException("PARTITION_WATERMARK_REGRESSION");
            if(event.image()==null)resolved[partition]=position;
            else if(position>delivered){
                var rows=pending.computeIfAbsent(position,k->new ArrayList<>());
                if(rows.size()>=transactionLimit||++count>bufferLimit)
                    throw new IllegalStateException("PARTITION_BUFFER_LIMIT");
                rows.add(new Row<>(partition,offset,ordinal,event.image()));
                references.get(partition).merge(offset,1,Integer::sum);
            }
            ordinal++;
        }
    }
    public long watermark(){return Arrays.stream(resolved).min().orElseThrow();}

    /** Persist resume together with position only after downstream acknowledgement. */
    public Batch<T> poll(){
        if(pending.isEmpty()||pending.firstKey()>=watermark())return null;
        var commit=pending.pollFirstEntry();
        var rows=commit.getValue();
        rows.sort(Comparator.comparingInt(Row<T>::partition).thenComparingLong(Row<T>::offset).thenComparingInt(Row<T>::ordinal));
        for(var row:rows)references.get(row.partition()).compute(row.offset(),(k,n)->n==1?null:n-1);
        // One transport record can contain several commits. Retain it until the last is delivered.
        long[] resume=next.clone();
        for(int i=0;i<next.length;i++)if(!references.get(i).isEmpty())resume[i]=references.get(i).firstKey();
        delivered=commit.getKey();
        count-=rows.size();
        return new Batch<>(delivered,resume,rows.stream().map(Row::image).toList());
    }
}
