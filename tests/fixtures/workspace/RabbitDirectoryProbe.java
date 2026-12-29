import com.sun.net.httpserver.HttpServer;
import io.github.rivomesh.api.MessageDirectory.*;
import io.github.rivomesh.api.MessageSourceProvider.*;
import io.github.rivomesh.cdc.RabbitQueueSourceProvider;
import java.net.InetSocketAddress;
import java.util.*;

public class RabbitDirectoryProbe {
    public static void main(String[] args) throws Exception {
        if (args.length == 1) {
            var saved = new Settings(new Login("amqp://127.0.0.1/%2F","probe",System.getenv("QUEUE_TEST_SECRET"),List.of()),
                    "probe",Map.of("adminUrl",args[0]));
            var queues = new RabbitQueueSourceProvider().explore(saved,new Request(Kind.ROOT,"",0));
            var provider = new RabbitQueueSourceProvider();
            if (queues.items().stream().noneMatch(x->x.name().equals("inbox") && "1".equals(x.fields().get("messages_ready"))))
                throw new AssertionError(queues);
            var exchanges = provider.explore(saved,new Request(Kind.EXCHANGES,"/",0));
            if (exchanges.items().stream().noneMatch(x->x.name().equals("sales") && "topic".equals(x.fields().get("type")) && "1".equals(x.fields().get("publish_in"))))
                throw new AssertionError(exchanges);
            for (var request : List.of(new Request(Kind.EXCHANGE,"sales",0),new Request(Kind.QUEUE,"inbox",0))) {
                var routes = provider.explore(saved,request);
                if (routes.items().stream().noneMatch(x->"order.*".equals(x.fields().get("routingKey"))
                        && "sales".equals(x.fields().get("exchangeName")) && "inbox".equals(x.fields().get("destinationName"))))
                    throw new AssertionError(routes);
            }
            System.out.println("PASS live exchanges and bidirectional routing");
            var stream = new io.github.rivomesh.cdc.RabbitStreamSourceProvider();
            if (!"RABBITMQ_QUEUE".equals(provider.product()) || !"RABBITMQ_STREAM".equals(stream.product()))
                throw new AssertionError("Unexpected RabbitMQ provider");
            var login = new Settings(saved.login(),"probe", Map.of("host","127.0.0.1","vhost","/","port",System.getenv("STREAM_TEST_PORT")));
            var page = stream.explore(login,new Request(Kind.STREAM,"events",0));
            if (!"MISSING".equals(page.items().getFirst().fields().get("earliestOffset"))) throw new AssertionError(page);
            var filled = stream.explore(login,new Request(Kind.STREAM,"filled",0)).items().getFirst().fields();
            if (!"0".equals(filled.get("earliestOffset")) || !"0".equals(filled.get("committedChunkId")))
                throw new AssertionError(filled);
            System.out.println("PASS live Stream empty and populated extents " + filled);
            return;
        }
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            var uri = exchange.getRequestURI();
            if (!"GET".equals(exchange.getRequestMethod()) || !"/api/queues/%2F".equals(uri.getRawPath())
                    || !uri.getQuery().contains("page_size=49")) throw new AssertionError();
            int page = uri.getQuery().contains("&page=2&") ? 2 : 1;
            byte[] body = """
                    {"page":%d,"page_count":2,"items":[{"name":"orders","vhost":"%s","messages_ready":3,"arguments":{"secret":1}}]}
                    """.formatted(page, page == 1 ? "/" : "other").getBytes();
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) { out.write(body); }
        });
        server.start();
        try {
            var settings = new Settings(new Login("amqp://127.0.0.1/%2F","test","test",List.of()),"probe",
                    Map.of("adminUrl","http://127.0.0.1:" + server.getAddress().getPort()));
            var provider = new RabbitQueueSourceProvider();
            var result = provider.explore(settings,new Request(Kind.ROOT,"",0));
            if (result.next()!=50 || !result.items().contains(new Item(Kind.QUEUE,"orders",true,
                    Map.of("vhost","/","messages_ready","3")))) throw new AssertionError();
            try {
                provider.explore(settings,new Request(Kind.ROOT,"",50));
                throw new AssertionError();
            } catch (Failure expected) {
                if (expected.problem != Problem.UNAVAILABLE) throw expected;
            }
            try {
                provider.explore(settings,new Request(Kind.QUEUE,"..",0));
                throw new AssertionError();
            } catch (IllegalArgumentException expected) { }
            System.out.println("PASS queue management pagination, metrics allowlist and vhost isolation");
        } finally { server.stop(0); }
    }
}
