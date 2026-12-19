import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

public class SearchBrowseProbe {
    public static void main(String[] args) throws Exception {
        var provider = new OpenSearchSnapshotProvider();
        var login = new Login(args[0],null,null,null);
        var input = Codec.JSON.createObjectNode().put("operation","mapping").put("index","fixture");
        if(provider.query(login,input,20).rows().stream().noneMatch(r->r.get(0).equals("label") && r.get(1).equals("keyword")))
            throw new AssertionError("mapping");
        input.put("operation","search");
        input.putObject("term").put("label","match");
        var page = provider.query(login,input,1);
        if(!page.truncated() || page.rows().size()!=1)throw new AssertionError("page limit");
        input.put("from",1);
        var next = provider.query(login,input,1);
        if(next.rows().size()!=1 || page.rows().getFirst().getFirst().equals(next.rows().getFirst().getFirst()))
            throw new AssertionError("same page");
        input.put("from",2);
        if(!provider.query(login,input,1).rows().isEmpty())throw new AssertionError("term");
        input.put("from",0).putObject("term").put("label","large");
        if(!provider.query(login,input,1).truncated())throw new AssertionError("missing clip notice");
        for(var request:List.of(input.deepCopy().put("from",10001),input.deepCopy().put("script","ignored"),
                input.deepCopy().put("index","rivo-os-hidden"),input.deepCopy().put("index","*"))){
            try {provider.query(login,request,1);throw new AssertionError("unbounded request");}
            catch(IllegalArgumentException expected){}
        }
        try {
            OpenSearchHttp.completeSearch(Codec.JSON.readTree("{\"timed_out\":true,\"_shards\":{\"failed\":0},\"hits\":{\"hits\":[]}}"));
            throw new AssertionError("timeout");
        }catch(io.github.rivomesh.SyncFailure expected){}
        System.out.println("PASS mapping, term, paging, clipping, hidden index and synthetic timeout");
    }
}
