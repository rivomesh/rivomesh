package io.github.rivomesh.platform;

import java.time.Clock;
import java.util.*;

/** Node-local bounded reads. No JDBC connection or transaction survives the first request. */
final class WorkspaceTablePages {
    record Owner(String sessionHash, String authorization, String tenant, String actor,
                 String connection, String revision, String profile, String database, String schema, String table) {}
    record Page(ConnectionQuery.Result result, String token, int start, int total) {}
    private record Snapshot(Owner owner, ConnectionQuery.Result result, long expiry, int weight) {}
    static final int SIZE = 50;
    private static final int MAX_WEIGHT = 4_000_000;
    private final Map<String,Snapshot> cache = new LinkedHashMap<>();
    private final Clock clock;

    WorkspaceTablePages(Clock clock) { this.clock=clock; }

    private void purge() {
        long now=clock.millis();
        cache.values().removeIf(item -> item.expiry()<=now);
    }

    synchronized Page first(Owner owner, ConnectionQuery.Result result) {
        int count=result.rows().size();
        if (count<=SIZE) return new Page(result,null,0,count);
        int weight=count*result.columns().size()*16;
        for (var row:result.rows()) for (String cell:row)
            if (cell!=null) weight+=cell.length();
        if (weight>MAX_WEIGHT) throw new ConnectionQuery.Failure(ConnectionQuery.Code.BUSY);
        purge();
        // Evict the requesting connection's own pages before displacing another tenant.
        trim(owner,true,8,2_000_000,weight);
        trim(owner,false,16,3_000_000,weight);
        int used=cache.values().stream().mapToInt(Snapshot::weight).sum();
        while (cache.size()>=32 || used+weight>MAX_WEIGHT)
            used-=cache.remove(cache.keySet().iterator().next()).weight();
        String token=UUID.randomUUID().toString();
        cache.put(token,new Snapshot(owner,result,clock.millis()+120_000,weight));
        return slice(result,token,0);
    }

    private void trim(Owner owner,boolean connection,int count,int capacity,int incoming) {
        if (incoming>capacity) throw new ConnectionQuery.Failure(ConnectionQuery.Code.BUSY);
        var matches=cache.entrySet().stream().filter(e -> {
            var other=e.getValue().owner();
            return Objects.equals(owner.tenant(),other.tenant())
                    && (!connection || owner.connection().equals(other.connection()));
        }).toList();
        int used=matches.stream().mapToInt(e->e.getValue().weight()).sum();
        for(int i=0; matches.size()-i>=count || used+incoming>capacity; i++)
            used-=cache.remove(matches.get(i).getKey()).weight();
    }

    synchronized Page read(Owner owner,String token,int start) {
        purge();
        var item=cache.get(token);
        if (item==null || !item.owner().equals(owner))
            throw new TaskService.Conflict("CONNECTION_QUERY_PAGE_EXPIRED");
        if (start<0 || start%SIZE!=0 || start>=item.result().rows().size())
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        return slice(item.result(),token,start);
    }

    private static Page slice(ConnectionQuery.Result data,String token,int start) {
        int total=data.rows().size();
        var rows=data.rows().subList(start,Math.min(start+SIZE,total));
        return new Page(new ConnectionQuery.Result(data.queryId(),data.revision(),data.executor(),
                data.observedAt(),data.columns(),rows,data.truncated(),data.origin(),data.moreRows(),data.clipped()),
                token,start,total);
    }
}
