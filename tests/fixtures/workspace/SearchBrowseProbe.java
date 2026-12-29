import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

public class SearchBrowseProbe {
    public static void main(String[] args) throws Exception {
        var provider = new OpenSearchSnapshotProvider();
        var login = new Login(args[0],"fixture_reader",System.getenv("RM_SEARCH_PASSWORD"),null);
        var templates = new HashSet<String>();
        for(var example:provider.workspaceExamples()){
            var request=Codec.JSON.readTree(example.query().replace("example","fixture"));
            String operation = request.required("operation").asText();
            templates.add(request.has("term") ? operation + ".term" : operation);
            if(request.has("index")) provider.query(login,request,10);
        }
        if (!templates.containsAll(Set.of("indices","health","stats","resolve","document","mapping","search","search.term")))
            throw new AssertionError("editor templates " + templates);
        var input = Codec.JSON.createObjectNode().put("operation","mapping").put("index","fixture");
        if(provider.query(login,input,20).rows().stream().noneMatch(r->r.get(0).equals("label") && r.get(1).equals("keyword")))
            throw new AssertionError("mapping");
        for(String op:List.of("mapping","search")){
            try {
                provider.query(login,input.deepCopy().put("operation",op).put("index","privatefixture"),20);
                throw new AssertionError("restricted index returned");
            }catch(io.github.rivomesh.SyncFailure denied){
                if(!"OPENSEARCH_PERMISSION_DENIED".equals(denied.code))throw denied;
            }
        }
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
        System.out.println("PASS restricted credentials, templates, mapping, term, paging, clipping, hidden index and synthetic timeout");
    }
}
