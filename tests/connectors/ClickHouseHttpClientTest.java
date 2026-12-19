package io.github.rivomesh.cdc;

import com.sun.net.httpserver.*;
import io.github.rivomesh.SyncFailure;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ClickHouseHttpClientTest {
    interface Handler{void handle(HttpExchange exchange)throws Exception;}
    void server(Handler handler,Handler test)throws Exception{
        HttpServer server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),8);
        server.createContext("/",exchange->{try{handler.handle(exchange);}catch(Exception failure){throw new java.io.IOException(failure);}finally{exchange.close();}});server.start();
        try{current="http://127.0.0.1:"+server.getAddress().getPort();test.handle(null);}finally{server.stop(0);}
    }
    String current;
    ClickHouseHttpClient client()throws Exception{ClickHouseHttpClient.Settings s=new ClickHouseHttpClient.Settings();s.url=current;s.username="sync";s.password="private-password";return new ClickHouseHttpClient(s);}
    static void reply(HttpExchange exchange,int status,String body)throws Exception{byte[] bytes=body.getBytes(StandardCharsets.UTF_8);exchange.sendResponseHeaders(status,bytes.length==0?-1:bytes.length);if(bytes.length>0)exchange.getResponseBody().write(bytes);}
    @Test void jdbcAddressesKeepTlsAndDatabaseLocalToTheClient() throws Exception {
        var address = ClickHouseEndpoint.parse("jdbc:clickhouse://a:21426,b:21426/my_db?ssl=true&sslmode=none");
        assertEquals(List.of(URI.create("https://a:21426/"),URI.create("https://b:21426/")),address.origins());
        assertEquals("my_db",address.database());
        assertTrue(address.insecureTls());
        assertFalse(ClickHouseEndpoint.parse("jdbc:clickhouse://a:8443/db?ssl=true").insecureTls());
        for (String invalid : List.of("a:8123,,b:8123/db","a:0","user@a:8123/db","a:8123/db?query=DROP",
                "a:8123/db?sslmode=none","a:8123/db?ssl=true&ssl=false","a:8123/db?ssl=true&sslmode=other",
                "a:8123/db%0a","a:8123/db/path","a:8123,b:99999/db"))
            assertThrows(IllegalArgumentException.class,()->ClickHouseEndpoint.parse("jdbc:clickhouse://"+invalid));
    }

    @Test void jdbcInsecureModeIsIsolatedFromStrictConnections(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var store = dir.resolve("server.p12");
        var tool = java.nio.file.Path.of(System.getProperty("java.home"),"bin","keytool");
        var keygen = new ProcessBuilder(tool.toString(),"-genkeypair","-alias","test","-dname","CN=test.invalid",
                "-keyalg","RSA","-keystore",store.toString(),"-storetype","PKCS12","-storepass","fixture")
                .redirectErrorStream(true).start();
        assertEquals(0,keygen.waitFor(),()->"Temporary TLS certificate generation failed");
        var keys = java.security.KeyStore.getInstance(store.toFile(),"fixture".toCharArray());
        var factory = javax.net.ssl.KeyManagerFactory.getInstance(javax.net.ssl.KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keys,"fixture".toCharArray());
        var context = javax.net.ssl.SSLContext.getInstance("TLS");
        context.init(factory.getKeyManagers(),null,null);
        var server = HttpsServer.create(new InetSocketAddress("127.0.0.1",0),8);
        var requests = new AtomicInteger();
        server.setHttpsConfigurator(new HttpsConfigurator(context));
        server.createContext("/",exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                exchange.sendResponseHeaders(200,-1);
            }
        });
        server.start();
        try {
            String url = "jdbc:clickhouse://127.0.0.1:"+server.getAddress().getPort()+"/reporting?ssl=true";
            current = url+"&sslmode=none";
            try (var c=client()) { c.execute("SELECT 1"); }
            current = url;
            try (var c=client()) {
                assertEquals("CLICKHOUSE_TLS_REJECTED",assertThrows(SyncFailure.class,()->c.execute("SELECT 1")).code);
            }
            assertEquals(1,requests.get());
        } finally { server.stop(0); }
    }

    @Test void jdbcFailoverPrecedesSendingAndExplicitWorkspaceDatabaseWins() throws Exception {
        var received = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        server(exchange -> {
            exchange.getRequestBody().readAllBytes();
            received.add(exchange.getRequestHeaders().getFirst("X-ClickHouse-Database")+" "+exchange.getRequestURI().getQuery());
            reply(exchange,200,"{\"meta\":[],\"data\":[],\"rows\":0}");
        },ignored -> {
            int closedPort;
            try (var unused = new ServerSocket(0)) { closedPort = unused.getLocalPort(); }
            current="jdbc:clickhouse://127.0.0.1:"+closedPort+","+current.substring(7)+"/my_db?ssl=false";
            try (var c=client()) {
                c.query("SELECT 1");
                c.runStatement("SELECT 1","selected_db");
            }
            assertEquals(2,received.size());
            assertTrue(received.remove().startsWith("my_db "));
            String selected=received.remove();
            assertTrue(selected.startsWith("null ") && selected.contains("&database=selected_db"));
        });
    }

    @Test void postsCredentialsInHeadersAndRequiresCompleteJson()throws Exception{
        server(exchange->{assertEquals("POST",exchange.getRequestMethod());assertFalse(exchange.getRequestURI().toString().contains("private"));assertTrue(exchange.getRequestURI().getQuery().contains("wait_end_of_query=1"));assertEquals("Basic "+Base64.getEncoder().encodeToString("sync:private-password".getBytes(StandardCharsets.UTF_8)),exchange.getRequestHeaders().getFirst("Authorization"));reply(exchange,200,"{\"meta\":[{\"name\":\"n\",\"type\":\"UInt64\"}],\"data\":[[\"18446744073709551615\"]],\"rows\":1}");},ignored->{try(ClickHouseHttpClient c=client()){assertEquals("18446744073709551615",c.query("SELECT 1").path("data").get(0).get(0).asText());}});
    }
    @Test void http200WithAppendedExceptionCannotBecomeAnAcknowledgement()throws Exception{
        server(exchange->reply(exchange,200,"{\"meta\":[],\"data\":[],\"rows\":0}\nCode: 395. DB::Exception: secret row"),ignored->{try(ClickHouseHttpClient c=client()){SyncFailure f=assertThrows(SyncFailure.class,()->c.query("SELECT 1"));assertEquals("CLICKHOUSE_RESPONSE_INVALID",f.code);assertFalse(f.getMessage().contains("secret"));}});
        server(exchange->reply(exchange,200,"Code: 395. DB::Exception: secret row"),ignored->{try(ClickHouseHttpClient c=client()){assertEquals("CLICKHOUSE_UNEXPECTED_COMMAND_RESPONSE",assertThrows(SyncFailure.class,()->c.execute("INSERT INTO t VALUES (1)")).code);}});
    }
    @Test void neverFollowsRedirectOrRetriesAmbiguousWrites()throws Exception{
        AtomicInteger requests=new AtomicInteger();
        server(exchange->{requests.incrementAndGet();exchange.getResponseHeaders().set("Location",current+"/elsewhere");reply(exchange,307,"");},ignored->{try(ClickHouseHttpClient c=client()){assertEquals("CLICKHOUSE_REDIRECT_REQUIRES_PLAN",assertThrows(SyncFailure.class,()->c.execute("INSERT INTO t VALUES (1)")).code);assertEquals(1,requests.get());}});
    }
    @Test void exceptionHeaderAndOversizedBodyFailWithoutLeakingContents()throws Exception{
        server(exchange->{exchange.getResponseHeaders().set("X-ClickHouse-Exception-Code","241");reply(exchange,500,"secret SQL and credentials");},ignored->{try(ClickHouseHttpClient c=client()){SyncFailure f=assertThrows(SyncFailure.class,()->c.execute("INSERT INTO t VALUES (1)"));assertEquals("CLICKHOUSE_SERVER_241",f.code);assertFalse(f.getMessage().contains("secret"));}});
        server(exchange->reply(exchange,200,String.join("",Collections.nCopies(2048,"x"))),ignored->{ClickHouseHttpClient.Settings s=new ClickHouseHttpClient.Settings();s.url=current;s.username="sync";s.password="private";s.maximumResponseBytes=1024;try(ClickHouseHttpClient c=new ClickHouseHttpClient(s)){assertEquals("CLICKHOUSE_RESPONSE_LIMIT",assertThrows(SyncFailure.class,()->c.execute("SELECT 1")).code);}});
    }
    @Test void connectionLossAfterReceivingTheBodyDoesNotReplayTheWrite()throws Exception{
        AtomicInteger requests=new AtomicInteger();
        server(exchange->{requests.incrementAndGet();byte[] buffer=new byte[256];while(exchange.getRequestBody().read(buffer)!=-1){/* receive the entire write, then lose its response */}},ignored->{try(ClickHouseHttpClient c=client()){SyncFailure f=assertThrows(SyncFailure.class,()->c.execute("INSERT INTO t VALUES (1)"));assertEquals("CLICKHOUSE_CONNECTION_RETRY",f.code);assertTrue(f.retryable);assertEquals(1,requests.get(),"HTTP transport replayed an ambiguous write");}});
    }

    @Test void keeperModeRequestsASequentialMajorityAndLeavesUnrelatedErrorsPermanent() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        server(exchange -> {
            String query = exchange.getRequestURI().getQuery();
            assertTrue(query.contains("insert_quorum=2"));
            assertTrue(query.contains("insert_quorum_parallel=0"));
            assertTrue(query.contains("select_sequential_consistency=1"));
            exchange.getResponseHeaders().set("X-ClickHouse-Exception-Code",
                    attempts.incrementAndGet() == 1 ? "289" : "241");
            reply(exchange, 500, "untrusted native error details");
        }, ignored -> {
            var settings = new ClickHouseHttpClient.Settings();
            settings.url = current;
            settings.username = "sync";
            settings.password = "fixture";
            settings.keeperReplicas = 3;
            try (var client = new ClickHouseHttpClient(settings)) {
                var lag = assertThrows(SyncFailure.class, () -> client.query("SELECT 1"));
                assertEquals("CLICKHOUSE_SERVER_289", lag.code);
                assertTrue(lag.retryable);
                var permanent = assertThrows(SyncFailure.class, () -> client.execute("INSERT INTO t VALUES (1)"));
                assertEquals("CLICKHOUSE_SERVER_241", permanent.code);
                assertFalse(permanent.retryable);
                assertEquals(2, attempts.get());
            }
            settings.keeperReplicas = 2;
            assertThrows(IllegalArgumentException.class, () -> new ClickHouseHttpClient(settings));
        });
    }
}
