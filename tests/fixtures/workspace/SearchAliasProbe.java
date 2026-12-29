import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

class SearchAliasProbe {
    public static void main(String[] args)throws Exception {
        var login=new Login(args[0],"admin",System.getenv("SEARCH_FIXTURE_SECRET"),null);
        var api=new OpenSearchHttp(args[0],"admin",System.getenv("SEARCH_FIXTURE_SECRET"));
        var provider=new OpenSearchSnapshotProvider();
        var req=Codec.JSON.createObjectNode().put("operation","resolve").put("index","visible");
        var info=provider.query(login,req,1).rows().getFirst();
        if(!"fixture".equals(info.get(1)) || !"true".equals(info.get(3))) throw new AssertionError(info);
        req.put("operation","document").put("id","0").put("uuid",info.get(2));
        var hit=provider.query(login,req,1).rows().getFirst();
        if(!"0".equals(hit.get(2)) || Long.parseLong(hit.get(4))<1) throw new AssertionError(hit);
        if(!provider.query(login,req.put("id","2"),1).rows().isEmpty()) throw new AssertionError("filter");
        api.json("POST","/_aliases",Map.of("actions",List.of(
            Map.of("remove",Map.of("index","fixture","alias","visible")),
            Map.of("add",Map.of("index","privatefixture","alias","visible")))));
        try { provider.query(login,req,1); throw new AssertionError("drift"); }
        catch(IllegalArgumentException expected) {}
        System.out.println("PASS filtered alias, document version and stale UUID rejection");
    }
}
