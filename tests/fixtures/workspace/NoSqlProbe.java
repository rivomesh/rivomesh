import redis.clients.jedis.StreamEntryID;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.RedisKeyValueWorkspace;
import io.github.rivomesh.cdc.MongoWorkspace;
import io.github.rivomesh.Model;
import java.util.*;

public class NoSqlProbe {
    static void check(boolean valid) { if (!valid) throw new AssertionError(); }

    public static void main(String[] args) throws Exception {
        var redis = "redis://127.0.0.1:"+args[0]+"/0";
        var seen = new HashSet<String>();
        String cursor = "0";
        int pages = 0;
        do {
            var request = Map.of("operation","scan","pattern","fixture:*","cursor",cursor);
            var result = RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(request),8);
            check(++pages<=128 && result.rows().size()<=200);
            cursor = result.rows().getFirst().getFirst();
            for(var row:result.rows())if(row.get(1)!=null)seen.add(row.get(1));
        } while(!cursor.equals("0"));
        check(pages>1 && seen.size()==128);
        for(String op:List.of("ttl","type")) {
            var request = Map.of("operation",op,"key","fixture:1");
            String value = RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(request),1).rows().getFirst().get(1);
            check(op.equals("ttl") ? Long.parseLong(value)>0 : value.equals("string"));
        }
        try (var client = new redis.clients.jedis.Jedis(java.net.URI.create(redis))) {
            for (int i=0;i<73;i++) {
                String member = "item:"+i;
                client.hset("hash",member,"v"+i);
                client.rpush("list",member);
                client.sadd("set",member);
                client.zadd("sorted",i+0.5,member);
                client.xadd("events",StreamEntryID.NEW_ENTRY,Map.of("id",member));
            }
            client.set("binary".getBytes(java.nio.charset.StandardCharsets.UTF_8),new byte[]{0, 1, (byte)0xff});
            client.rpush("large","x".repeat(9000));
        }
        cursor="0";
        seen.clear();
        do {
            var page = RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(
                    Map.of("operation","scan","cursor",cursor,"type","hash")),32);
            cursor=page.rows().getFirst().getFirst();
            for (var row:page.rows()) if (row.get(1)!=null) seen.add(row.get(1));
        } while (!cursor.equals("0"));
        check(seen.equals(Set.of("hash")));
        var fields = RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(
                Map.of("operation","hmget","key","hash","fields",List.of("item:3","absent","item:3"))),32);
        check(fields.rows().size()==3 && "v3".equals(fields.rows().getFirst().get(1))
                && fields.rows().get(1).get(1)==null && fields.rows().getLast().equals(fields.rows().getFirst()));
        var dbs=RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(Map.of("operation","databases")),100);
        check(Integer.parseInt(dbs.rows().getFirst().get(3))>0);
        System.out.println("PASS HMGET ordered fields, missing field and database counts");
        check(RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(
                Map.of("operation","hex","key","binary")),1).rows().getFirst().get(1).equals("0001ff"));
        for (var item : Map.of("listPage","list","sortedPage","sorted","hscan","hash","sscan","set","streamPage","events").entrySet()) {
            seen.clear();
            cursor="0";
            pages=0;
            do {
                var request = Map.of("operation",item.getKey(),"key",item.getValue(),"cursor",cursor);
                var page = RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(request),8);
                cursor=page.rows().getFirst().getFirst();
                check(++pages<=128 && page.rows().size()<=8);
                for (var row:page.rows()) {
                    if (row.get(1)==null) continue;
                    var member=row.get(item.getValue().equals("list")?2:1);
                    if (item.getValue().equals("events")) {
                        member=Model.JSON.readTree(row.get(2)).get("id").asText();
                        check(member.equals("item:"+seen.size()));
                    }
                    int index=Integer.parseInt(member.substring(5));
                    if (item.getValue().equals("list")) check(index==seen.size() && row.get(1).equals(""+index));
                    if (item.getValue().equals("sorted")) check(index==seen.size() && Double.parseDouble(row.get(2))==index+0.5);
                    if (item.getValue().equals("hash")) check(row.get(2).equals("v"+index));
                    seen.add(member);
                }
            } while(!cursor.equals("0"));
            check(seen.size()==73 && pages>1);
        }
        check(RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(
                Map.of("operation","listPage","key","large")),1).truncated());
        for (String invalid : List.of("-1","18446744073709551616","1.2")) {
            try {
                RedisKeyValueWorkspace.query(redis,"",null,Model.JSON.valueToTree(
                        Map.of("operation","listPage","key","list","cursor",invalid)),8);
                throw new AssertionError();
            } catch (IllegalArgumentException expected) { }
        }
        System.out.println("PASS Redis collection paging, scores, clipping, invalid cursors");
        System.out.println("PASS Redis bounded SCAN, type, TTL");
        var login = new Login("mongodb://127.0.0.1:"+args[1]+"/grid?directConnection=true","reader",System.getenv("GRID_SECRET"),null);
        var list = MongoWorkspace.query(login,Model.JSON.readTree("{\"operation\":\"collections\"}"),5);
        check(list.rows().equals(List.of(List.of("visible"))));
        var selection = new io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection("grid",null,null,null,5);
        var catalog = MongoWorkspace.catalog(login,selection);
        check(catalog.size()==1 && catalog.getFirst().name().equals("visible"));
        var find = Model.JSON.createObjectNode().put("operation","find").put("collection","visible");
        check(MongoWorkspace.query(login,find,4).truncated());
        find.putArray("projection").add("n");
        find.put("canonical",true);
        var page = MongoWorkspace.query(login,find,1);
        check(page.truncated() && page.rows().size()==1);
        var doc = Model.JSON.readTree(page.rows().getFirst().getFirst());
        check(!doc.has("other") && doc.at("/n/$numberLong").asText().equals("9223372036854775807"));
        var group = Model.JSON.createObjectNode().put("operation","groupSample").put("collection","visible").put("field","n");
        var grouped = MongoWorkspace.query(login,group,4);
        check(grouped.rows().size()==2 && grouped.rows().toString().contains("9223372036854775807"));
        group.put("field","$out");
        try { MongoWorkspace.query(login,group,4); throw new AssertionError(); }
        catch(IllegalArgumentException expected) { }
        var indexes = Model.JSON.createObjectNode().put("operation","indexes").put("collection","visible");
        check(MongoWorkspace.query(login,indexes,4).rows().getFirst().getFirst().equals("_id_"));
        find.put("collection","privateData");
        try { MongoWorkspace.query(login,find,1); throw new AssertionError(); }
        catch(com.mongodb.MongoException denied){check(denied.getCode()==13);}
        System.out.println("PASS MongoDB projection, canonical BSON, truncation, restricted collections");
    }
}
