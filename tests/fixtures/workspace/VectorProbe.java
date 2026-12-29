import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

class VectorProbe {
    public static void main(String[] args) throws Exception {
        var provider = new QdrantSnapshotProvider();
        var login = new Login(args[0],"",null,null);
        for (var sample:provider.workspaceExamples()) provider.query(login,Codec.JSON.readTree(sample.query()),2);
        var req=Codec.JSON.createObjectNode().put("operation","describe").put("collection","orders");
        var info=provider.query(login,req,1).rows().getFirst();
        if(!info.get(1).equals("3") || !info.get(2).equals("Cosine")) throw new AssertionError(info);
        req.put("binding",info.get(5)).put("operation","point").put("id","9007199254740993");
        if(!provider.query(login,req,1).rows().getFirst().getFirst().equals("9007199254740993")) throw new AssertionError();
        if(!provider.query(login,req.put("id","2"),1).truncated()) throw new AssertionError();
        req.remove("id");
        req.put("operation","nearest").putArray("vector").add(1).add(0).add(0);
        var top=provider.query(login,req,1);
        if(!top.truncated() || top.rows().size()!=1 || !top.rows().getFirst().getFirst().equals("1"))throw new AssertionError(top);
        var filtered=req.deepCopy();
        filtered.putArray("vector").add(0).add(1).add(0);
        filtered.putObject("match").put("label","first");
        var only=provider.query(login,filtered,2);
        if(only.rows().size()!=1 || !only.rows().getFirst().getFirst().equals("1"))throw new AssertionError(only);
        for(var bad:List.of(req.deepCopy().put("match","raw"),req.deepCopy().put("limit",500),req.deepCopy().put("collection","../escape"),
                Codec.JSON.readTree("{\"operation\":\"nearest\",\"collection\":\"orders\",\"vector\":[1]}"))){
            try {provider.query(login,bad,20);throw new AssertionError();}
            catch(IllegalArgumentException expected){}
        }
        var server=new QdrantHttp(args[0],null);
        server.json("PUT","/collections/changed",Map.of("vectors",Map.of("size",3,"distance","Cosine")));
        server.json("POST","/collections/aliases",Map.of("actions",List.of(
                Map.of("delete_alias",Map.of("alias_name","orders")),
                Map.of("create_alias",Map.of("alias_name","orders","collection_name","changed")))));
        try {provider.query(login,req,1);throw new AssertionError("drift");}
        catch(io.github.rivomesh.SyncFailure expected){if(!expected.code.equals("QDRANT_BINDING_CHANGED")) throw expected;}
        System.out.println("PASS Qdrant alias drift");
        System.out.println("PASS Qdrant dimensions, alias, top-k, exact ID, clipping and invalid requests");
    }
}
