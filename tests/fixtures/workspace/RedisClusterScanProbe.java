import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.cdc.RedisKeyValueWorkspace;
import java.util.HashSet;

public class RedisClusterScanProbe {
    public static void main(String[] args) throws Exception {
        var mapper=new ObjectMapper();
        String cursor="0";
        var keys=new HashSet<String>();
        var nodes=new HashSet<String>();
        for(int i=0;i<80;i++){
            var query=mapper.createObjectNode().put("operation","scan").put("type","string").put("cursor",cursor);
            var result=RedisKeyValueWorkspace.query(args[0],"",null,query,4);
            cursor=result.rows().getFirst().getFirst();
            for(var row:result.rows()){
                nodes.add(row.get(2));
                if(row.get(1)!=null)keys.add(row.get(1));
            }
            if(i==0){
                if(cursor.equals("0"))throw new AssertionError();
                var drift=query.put("cursor","00000000-0000-0000-0000-000000000000:0:0");
                if(!RedisKeyValueWorkspace.query(args[0],"",null,drift,4).rows().getFirst().get(2).equals("drift"))
                    throw new AssertionError();
            }
            if(cursor.equals("0"))break;
        }
        if(!cursor.equals("0"))throw new AssertionError();
        if(args.length==2){
            if(!nodes.contains("partial")||keys.size()>=24)throw new AssertionError();
            System.out.println("PASS Redis cluster untrusted peer skipped");
            return;
        }
        if(nodes.size()!=3||keys.size()!=24)throw new AssertionError(nodes+" "+keys.size());
        for(String key:keys){
            var query=mapper.createObjectNode().put("operation","get").put("key",key);
            if(!RedisKeyValueWorkspace.query(args[0],"",null,query,4).rows().getFirst().get(1).equals(key))
                throw new AssertionError();
        }
        System.out.println("PASS Redis three primaries, bounded traversal, topology drift and routed GET");
    }
}
