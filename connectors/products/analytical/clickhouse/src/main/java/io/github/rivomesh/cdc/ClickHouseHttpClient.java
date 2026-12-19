package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.*;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.AnalyticalHttpLimits;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.X509TrustManager;
import java.security.cert.X509Certificate;

/** Bounded HTTP boundary. Callers own idempotency; ambiguous writes are never retried here. */
public final class ClickHouseHttpClient implements AutoCloseable {
    public static final class Settings extends AnalyticalHttpLimits {
        public String url,username,password;
        public int keeperReplicas;
        boolean closeConnectionAfterRequest;
    }
    private final ClickHouseEndpoint address;
    private final SSLSocketFactory unverified;
    private URI selected;
    private final URL endpoint, workspaceEndpoint;

    public static void validateEndpoint(String url) {
        if (url == null) throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        ClickHouseEndpoint.parse(url);
    }

    // Opt-in for this client's explicit ssl=true&sslmode=none only. Never change JVM defaults.
    private static SSLSocketFactory unverifiedTls() throws Exception {
        var context = SSLContext.getInstance("TLS");
        context.init(null, new X509TrustManager[]{new X509TrustManager() {
            public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
            public void checkClientTrusted(X509Certificate[] chain, String authType) { throw new UnsupportedOperationException(); }
            public void checkServerTrusted(X509Certificate[] chain, String authType) { /* explicitly disabled */ }
        }}, null);
        return context.getSocketFactory();
    }
    private final int keeperReplicas;
    private final boolean closeConnectionAfterRequest;
    private final String authorization;
    private final int connectTimeout,requestTimeout,requestLimit,responseLimit;
    private final ObjectMapper json=new ObjectMapper().enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public ClickHouseHttpClient(Settings settings)throws Exception{
        this(settings, settings == null ? null : settings.username, settings == null ? null : settings.password);
    }

    ClickHouseHttpClient(Settings settings, String username, String password) throws Exception {
        if(settings==null||settings.url==null)throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        address = ClickHouseEndpoint.parse(settings.url);
        unverified = address.insecureTls() ? unverifiedTls() : null;
        if(username==null||username.isEmpty()||username.contains(":")||password==null
                ||username.chars().anyMatch(c->c<32||c==127)||password.chars().anyMatch(c->c<32||c==127)
                ||!settings.validHttpLimits())
            throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        keeperReplicas=settings.keeperReplicas;
        closeConnectionAfterRequest=settings.closeConnectionAfterRequest;
        if(keeperReplicas!=0&&(keeperReplicas<3||keeperReplicas>9))
            throw new IllegalArgumentException("CLICKHOUSE_KEEPER_REPLICA_COUNT_INVALID");
        connectTimeout=settings.connectTimeoutMillis;requestTimeout=settings.requestTimeoutMillis;requestLimit=settings.maximumRequestBytes;responseLimit=settings.maximumResponseBytes;
        String base=address.origins().getFirst().toASCIIString();
        String quorum=keeperReplicas==0?"":"&insert_quorum="+(keeperReplicas/2+1)
                +"&insert_quorum_parallel=0&insert_quorum_timeout="+Math.max(100,requestTimeout/2)
                +"&select_sequential_consistency=1&distributed_ddl_output_mode=none&distributed_ddl_task_timeout=0";
        endpoint=new URL(base+"?wait_end_of_query=1&send_progress_in_http_headers=0&async_insert=0&wait_for_async_insert=1&buffer_size="+responseLimit+quorum);
        workspaceEndpoint = new URL(base + "?wait_end_of_query=1&buffer_size=" + responseLimit + "&default_format=JSONCompact");
        authorization="Basic "+Base64.getEncoder().encodeToString((username+":"+password).getBytes(StandardCharsets.UTF_8));
    }
    private static SyncFailure failure(String code,boolean retry,Throwable cause){return new SyncFailure(code,"TARGET_HTTP",retry,code,cause,null,0,null);}
    private byte[] response(InputStream input)throws IOException,SyncFailure{
        if(input==null)return new byte[0];
        try(InputStream in=input;ByteArrayOutputStream output=new ByteArrayOutputStream()){
            byte[] buffer=new byte[8192];int size;while((size=in.read(buffer))!=-1){if(output.size()+size>responseLimit)throw failure("CLICKHOUSE_RESPONSE_LIMIT",false,null);output.write(buffer,0,size);}return output.toByteArray();
        }
    }
    private byte[] request(byte[] body, URL destination, boolean tabular) throws Exception {
        if(body==null||body.length==0||body.length>requestLimit)throw failure("CLICKHOUSE_REQUEST_LIMIT",false,null);
        HttpURLConnection connection=null;
        try{
            connection=connect(destination,body.length);
            send(connection, body);
            int status=connection.getResponseCode();
            if(status>=300&&status<400)throw failure("CLICKHOUSE_REDIRECT_REQUIRES_PLAN",false,null);
            byte[] result=response(status>=400?connection.getErrorStream():connection.getInputStream());
            String code=connection.getHeaderField("X-ClickHouse-Exception-Code");
            if(code!=null&&!code.equals("0"))throw failure(code.matches("[0-9]{1,6}")?"CLICKHOUSE_SERVER_"+code:"CLICKHOUSE_SERVER_ERROR",status==429||status==503||status==504||retryKeeperCode(code),null);
            if(status!=200)throw failure("CLICKHOUSE_HTTP_"+status,status==408||status==429||status==502||status==503||status==504,null);
            String encoding=connection.getContentEncoding();if(encoding!=null&&!encoding.equalsIgnoreCase("identity"))throw failure("CLICKHOUSE_UNEXPECTED_ENCODING",false,null);
            String format = connection.getHeaderField("X-ClickHouse-Format");
            if (tabular && format != null && !format.equals("JSONCompact"))
                throw failure("CLICKHOUSE_WORKSPACE_FORMAT_UNSUPPORTED", false, null);
            return result;
        }catch(SSLException rejected){
            Throwable cause=rejected.getCause();
            if(cause instanceof EOFException||cause instanceof SocketException||cause instanceof SocketTimeoutException)
                throw failure("CLICKHOUSE_CONNECTION_RETRY",true,rejected);
            throw failure("CLICKHOUSE_TLS_REJECTED",false,rejected);
        }catch(IOException unavailable){throw failure("CLICKHOUSE_CONNECTION_RETRY",true,unavailable);}
        finally{if(connection!=null)connection.disconnect();}
    }
    // Fail over only while establishing the first connection. Never replay an HTTP request
    // or switch nodes partway through a client's sequence of operations.
    private synchronized HttpURLConnection connect(URL destination, int length) throws IOException {
        var origins = selected == null ? address.origins() : List.of(selected);
        for (URI origin : origins) {
            var connection = (HttpURLConnection) origin.resolve(destination.getFile()).toURL().openConnection();
            try {
                configure(connection, length);
                connection.connect();
                selected = origin;
                return connection;
            } catch (IOException failure) {
                connection.disconnect();
                if (failure instanceof SSLException || origin.equals(origins.getLast())) throw failure;
            }
        }
        throw new ConnectException("CLICKHOUSE_CONNECTION_RETRY");
    }

    private void configure(HttpURLConnection connection, int length) throws IOException {
        if (unverified != null) {
            var tls = (HttpsURLConnection) connection;
            tls.setSSLSocketFactory(unverified);
            tls.setHostnameVerifier((host, session) -> true);
        }
        if (address.database() != null && !connection.getURL().getQuery().contains("&database="))
            connection.setRequestProperty("X-ClickHouse-Database", address.database());
        connection.setConnectTimeout(connectTimeout);connection.setReadTimeout(requestTimeout);connection.setInstanceFollowRedirects(false);
        connection.setRequestMethod("POST");connection.setDoOutput(true);connection.setFixedLengthStreamingMode(length);
        connection.setRequestProperty("Authorization",authorization);connection.setRequestProperty("Content-Type","application/octet-stream");connection.setRequestProperty("Accept-Encoding","identity");
        if(closeConnectionAfterRequest)connection.setRequestProperty("Connection","close");
    }

    private void send(HttpURLConnection connection, byte[] body) throws IOException {
        try(OutputStream output=connection.getOutputStream()){output.write(body);}
    }

    /** Streams a single read. The consumer validates the complete JSON document before accepting it. */
    public InputStream snapshot(String select) throws Exception {
        byte[] body = (select + " FORMAT JSONCompact").getBytes(StandardCharsets.UTF_8);
        if (body.length > requestLimit) throw failure("CLICKHOUSE_REQUEST_LIMIT", false, null);
        var connection = connect(workspaceEndpoint, body.length);
        try {
            send(connection, body);
            int status = connection.getResponseCode();
            String code = connection.getHeaderField("X-ClickHouse-Exception-Code");
            if (status != 200 || code != null && !"0".equals(code))
                throw failure("CLICKHOUSE_SNAPSHOT_REJECTED", status == 408 || status >= 500, null);
            String format = connection.getHeaderField("X-ClickHouse-Format");
            if (format != null && !"JSONCompact".equals(format))
                throw failure("CLICKHOUSE_RESPONSE_INVALID", false, null);
            return new FilterInputStream(connection.getInputStream()) {
                @Override public void close() throws IOException {
                    try { super.close(); } finally { connection.disconnect(); }
                }
            };
        } catch (Exception rejected) {
            connection.disconnect();
            throw rejected;
        }
    }

    private boolean retryKeeperCode(String code){
        // Native table availability and quorum outcomes.
        return keeperReplicas>0&&Set.of("242","254","285","286","289","319","999").contains(code);
    }
    public JsonNode query(String sql)throws Exception{
        return compactResult(request((sql+" FORMAT JSONCompact").getBytes(StandardCharsets.UTF_8), endpoint, false), json.reader());
    }

    /** Executes the original statement once and returns null for a command without a result set. */
    public JsonNode runStatement(String sql, String database) throws Exception {
        URL destination = database == null ? workspaceEndpoint : new URL(workspaceEndpoint.toExternalForm()
                + "&database=" + URLEncoder.encode(database, StandardCharsets.UTF_8));
        byte[] result = request(sql.getBytes(StandardCharsets.UTF_8), destination, true);
        return result.length == 0 ? null : compactResult(result, json.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS));
    }

    private JsonNode compactResult(byte[] result, ObjectReader reader) throws SyncFailure {
        try{
            JsonNode document=reader.readTree(result);
            if(document==null||!document.isObject()||!document.path("data").isArray()||!document.path("meta").isArray()||!document.path("rows").isIntegralNumber()||!document.path("rows").canConvertToLong()||document.path("rows").asLong()!=document.path("data").size())throw failure("CLICKHOUSE_RESPONSE_INVALID",false,null);
            for(JsonNode row:document.path("data"))if(!row.isArray()||row.size()!=document.path("meta").size())throw failure("CLICKHOUSE_RESPONSE_INVALID",false,null);
            return document;
        }catch(IOException invalid){throw failure("CLICKHOUSE_RESPONSE_INVALID",false,invalid);}
    }
    public void execute(String sql)throws Exception{execute(sql.getBytes(StandardCharsets.UTF_8));}
    public void execute(byte[] statementAndData)throws Exception{
        byte[] result=request(statementAndData, endpoint, false);
        if(!new String(result,StandardCharsets.UTF_8).trim().isEmpty())throw failure("CLICKHOUSE_UNEXPECTED_COMMAND_RESPONSE",false,null);
    }
    @Override public void close(){/* Each request owns and closes its connection. */}
}
