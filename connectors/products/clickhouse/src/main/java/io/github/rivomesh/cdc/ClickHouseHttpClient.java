package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.*;
import io.github.rivomesh.SyncFailure;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import javax.net.ssl.SSLException;

/** Bounded HTTP boundary. Callers own idempotency; ambiguous writes are never retried here. */
public final class ClickHouseHttpClient implements AutoCloseable {
    public static final class Settings {
        public String url,username,password;
        public int connectTimeoutMillis=5000,requestTimeoutMillis=30000;
        public int maximumRequestBytes=16*1024*1024,maximumResponseBytes=1024*1024;
        public int keeperReplicas;
        boolean closeConnectionAfterRequest;
    }
    private final URL endpoint, workspaceEndpoint;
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
        URI uri=URI.create(settings.url);
        if(!Arrays.asList("http","https").contains(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getQuery()!=null||uri.getFragment()!=null
                ||uri.getRawPath()!=null&&!uri.getRawPath().isEmpty()&&!uri.getRawPath().equals("/")
                ||username==null||username.isEmpty()||username.contains(":")||password==null
                ||username.chars().anyMatch(c->c<32||c==127)||password.chars().anyMatch(c->c<32||c==127)
                ||settings.connectTimeoutMillis<100||settings.connectTimeoutMillis>120000||settings.requestTimeoutMillis<100||settings.requestTimeoutMillis>120000
                ||settings.maximumRequestBytes<1024||settings.maximumRequestBytes>64*1024*1024||settings.maximumResponseBytes<1024||settings.maximumResponseBytes>16*1024*1024)
            throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        keeperReplicas=settings.keeperReplicas;
        closeConnectionAfterRequest=settings.closeConnectionAfterRequest;
        if(keeperReplicas!=0&&(keeperReplicas<3||keeperReplicas>9))
            throw new IllegalArgumentException("CLICKHOUSE_KEEPER_REPLICA_COUNT_INVALID");
        connectTimeout=settings.connectTimeoutMillis;requestTimeout=settings.requestTimeoutMillis;requestLimit=settings.maximumRequestBytes;responseLimit=settings.maximumResponseBytes;
        String base=uri.toASCIIString();if(!base.endsWith("/"))base+="/";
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
        HttpURLConnection connection=(HttpURLConnection)destination.openConnection();
        try{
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
        finally{connection.disconnect();}
    }
    private void send(HttpURLConnection connection, byte[] body) throws IOException {
        connection.setConnectTimeout(connectTimeout);connection.setReadTimeout(requestTimeout);connection.setInstanceFollowRedirects(false);
        connection.setRequestMethod("POST");connection.setDoOutput(true);connection.setFixedLengthStreamingMode(body.length);
        connection.setRequestProperty("Authorization",authorization);connection.setRequestProperty("Content-Type","application/octet-stream");connection.setRequestProperty("Accept-Encoding","identity");
        if(closeConnectionAfterRequest)connection.setRequestProperty("Connection","close");
        try(OutputStream output=connection.getOutputStream()){output.write(body);}
    }

    /** Streams a single read. The consumer validates the complete JSON document before accepting it. */
    public InputStream snapshot(String select) throws Exception {
        byte[] body = (select + " FORMAT JSONCompact").getBytes(StandardCharsets.UTF_8);
        if (body.length > requestLimit) throw failure("CLICKHOUSE_REQUEST_LIMIT", false, null);
        var connection = (HttpURLConnection) workspaceEndpoint.openConnection();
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
