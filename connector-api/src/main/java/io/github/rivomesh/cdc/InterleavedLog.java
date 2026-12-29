package io.github.rivomesh.cdc;

import java.util.*;

/**
 * Assemble normalized interleaved log units. Positions are opaque provider coordinates,
 * never incremented here. A provider supplies the exact next coordinate and strictly
 * ordered commit keys (including a tie breaker when timestamps alone are not unique).
 * Discard the instance on any boundary or decoding error.
 */
public final class InterleavedLog<P extends Comparable<P>,C extends Comparable<C>,T> {
    public record Checkpoint<P,C>(String origin,P restart,C committed){}
    public record Commit<P,C,T>(Checkpoint<P,C> position,List<T> rows){}
    private record Unit<P,T>(P start,List<T> rows,LinkedHashMap<String,Integer> marks){
        int size(){return rows.size()+marks.size();}
    }
    private final String origin;
    private final int limit;
    private final LinkedHashMap<String,Unit<P,T>> units=new LinkedHashMap<>();
    private final C baseline;
    private C delivered,previous;
    private P next;
    private int buffered;

    public InterleavedLog(String origin,Checkpoint<P,C> start,P oldest,P head,int limit){
        if(origin==null||origin.isBlank()||!origin.equals(start.origin())||limit<1
                ||start.restart().compareTo(oldest)<0||start.restart().compareTo(head)>0)
            throw new IllegalArgumentException("LOG_IDENTITY_OR_RETENTION_GAP");
        this.origin=origin;
        this.limit=limit;
        next=start.restart();
        delivered=baseline=Objects.requireNonNull(start.committed());
    }

    private void advance(String source,P current,P following,String id){
        if(!origin.equals(source)||!next.equals(current)||following.compareTo(current)<=0||id==null||id.isBlank())
            throw new IllegalStateException("LOG_RECORD_BOUNDARY");
        next=following;
    }

    public void row(String source,P current,P following,String id,T row){
        advance(source,current,following,id);
        if(++buffered>limit)throw new IllegalStateException("LOG_PENDING_LIMIT");
        units.computeIfAbsent(id,k->new Unit<>(current,new ArrayList<>(),new LinkedHashMap<>())).rows.add(Objects.requireNonNull(row));
    }

    /** Vendor decoder must supply stable savepoint identities, not a reused SQL label. */
    public void savepoint(String source,P current,P following,String id,String mark){
        advance(source,current,following,id);
        if(++buffered>limit)throw new IllegalStateException("LOG_PENDING_LIMIT");
        var unit=units.computeIfAbsent(id,k->new Unit<>(current,new ArrayList<>(),new LinkedHashMap<>()));
        if(mark==null||mark.isBlank()||unit.marks.putIfAbsent(mark,unit.rows.size())!=null)
            throw new IllegalStateException("LOG_SAVEPOINT_INVALID");
    }

    /** Retain the selected savepoint, discard nested marks even when no rows separate them. */
    public void rollbackTo(String source,P current,P following,String id,String mark){
        advance(source,current,following,id);
        var unit=units.get(id);
        if(unit==null||!unit.marks.containsKey(mark))throw new IllegalStateException("LOG_SAVEPOINT_MISSING");
        int before=unit.size();
        unit.rows.subList(unit.marks.get(mark),unit.rows.size()).clear();
        while(!mark.equals(unit.marks.lastEntry().getKey()))unit.marks.pollLastEntry();
        buffered-=before-unit.size();
    }

    /** Move past a non-row record without releasing the transaction's restart boundary. */
    public void pendingRecord(String source,P current,P following,String id){
        if(!units.containsKey(id))throw new IllegalStateException("LOG_UNKNOWN_PENDING_UNIT");
        advance(source,current,following,id);
    }

    /** Empty units are allowed when the source filters unrelated tables. */
    public void rollback(String source,P current,P following,String id){
        advance(source,current,following,id);
        var unit=units.remove(id);
        if(unit!=null)buffered-=unit.size();
    }

    public Optional<Commit<P,C,T>> commit(String source,P current,P following,String id,C key){
        advance(source,current,following,id);
        if(previous!=null&&key.compareTo(previous)<=0)throw new IllegalStateException("LOG_COMMIT_REGRESSION");
        previous=key;
        var unit=units.remove(id);
        if(unit==null)return Optional.empty();
        buffered-=unit.size();
        if(unit.rows.isEmpty()||key.compareTo(baseline)<=0)return Optional.empty();
        delivered=key;
        return Optional.of(new Commit<>(checkpoint(),List.copyOf(unit.rows)));
    }

    /** Only persist together with all of the commits returned so far. */
    public Checkpoint<P,C> checkpoint(){
        return new Checkpoint<>(origin,units.isEmpty()?next:units.firstEntry().getValue().start,delivered);
    }
}
