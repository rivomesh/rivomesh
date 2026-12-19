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
        find.put("collection","privateData");
        try { MongoWorkspace.query(login,find,1); throw new AssertionError(); }
        catch(com.mongodb.MongoException denied){check(denied.getCode()==13);}
        System.out.println("PASS MongoDB projection, canonical BSON, truncation, restricted collections");
    }
}
