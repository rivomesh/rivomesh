import com.sun.net.httpserver.HttpServer;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.hbase.HBaseSnapshotProvider;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

public class HBaseReadProbe {
    public static void main(String[] args) throws Exception {
        if(!HBaseReadProbe.class.desiredAssertionStatus())throw new AssertionError("use -ea");
        var reply=new AtomicReference<String>();
        var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/",exchange->{
            try(exchange){
                if (!exchange.getRequestMethod().equals("GET"))throw new AssertionError();
                byte[] body=reply.get().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200,body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try {
            var json=new ObjectMapper();
            var provider=new HBaseSnapshotProvider();
            var login=new Login("http://127.0.0.1:"+server.getAddress().getPort(),null,null,null);
            var request=json.createObjectNode().put("operation","families").put("table","demo:events");
            reply.set("""
                {"ColumnSchema":[{"name":"f","VERSIONS":3,"TTL":300},{"name":"g"}]}
                """);
            var families=provider.query(login,request,1);
            assert families.truncated() && families.rows().getFirst().equals(List.of("f","3","300"));
            String valid="""
                {"Row":[{"key":"aw==","Cell":[{"column":"Zjr/","timestamp":42,"$":"/wA="},
                       {"column":"Zzp4","timestamp":42,"$":""}]}]}
                """;
            reply.set(valid);
            request.put("operation","get").put("row","k").put("family","f").put("timestamp",42);
            assert provider.query(login,request,2).rows().equals(List.of(List.of("aw==","Zjr/","42","/wA=")));
            assert provider.query(login,request.put("timestamp",43),2).rows().isEmpty();
            request.remove("timestamp");
            for(var bad:List.of(valid.replace("aw==","AA=="),valid.replace("42","-1"),valid.replace("/wA=","..."))){
                reply.set(bad);
                try{provider.query(login,request,2);throw new AssertionError("invalid response");}
                catch(IllegalArgumentException expected){}
            }
            for(var operation:List.of("put","delete","scan")){
                try{provider.query(login,request.put("operation",operation),2);throw new AssertionError(operation);}
                catch(IllegalArgumentException expected){}
            }
            System.out.println("PASS HBase REST fixture families, bytes, timestamp, bounds and denied writes");
        } finally { server.stop(0); }
    }
}
