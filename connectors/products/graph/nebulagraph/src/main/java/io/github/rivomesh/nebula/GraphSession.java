package io.github.rivomesh.nebula;

import com.fasterxml.jackson.databind.JsonNode;
import com.vesoft.nebula.Value;
import com.vesoft.nebula.client.graph.data.HostAddress;
import com.vesoft.nebula.client.graph.net.SyncConnection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.Codec;
import java.net.URI;
import java.util.*;
import static java.nio.charset.StandardCharsets.UTF_8;

/** One authenticated graphd session per operation. Never accept raw queries from the workspace. */
final class GraphSession implements AutoCloseable {
    private final SyncConnection client = new SyncConnection();
    private final long session;

    static URI address(String endpoint) {
        try {
            URI uri = URI.create(endpoint);
            if ("nebula".equals(uri.getScheme()) && uri.getHost()!=null && uri.getPort()>0 && uri.getPort()<=65535
                    && uri.getUserInfo()==null && uri.getRawPath().isEmpty() && uri.getRawQuery()==null && uri.getRawFragment()==null)
                return uri;
        } catch (IllegalArgumentException | NullPointerException ignored) {}
        throw new IllegalArgumentException("NEBULA_ENDPOINT_INVALID");
    }

    GraphSession(Login login) throws Exception {
        URI uri = address(login.endpoint());
        try {
            client.open(new HostAddress(uri.getHost(),uri.getPort()),15000);
            session = client.authenticate(login.username(),login.credential()).getSessionId();
        } catch (Exception failure) {
            client.close();
            throw new IllegalStateException("NEBULA_LOGIN_FAILED");
        }
    }

    static boolean valid(String name) {
        return name!=null && name.matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}");
    }

    static String quote(String name) {
        if (!valid(name)) throw new IllegalArgumentException("NEBULA_NAME_INVALID");
        return "`"+name+"`";
    }

    JsonNode run(String statement) throws Exception { return run(statement,Map.of()); }

    JsonNode run(String statement, Map<String,String> params) throws Exception {
        var values = new HashMap<byte[],Value>();
        params.forEach((name,value)->values.put(name.getBytes(UTF_8),Value.sVal(value.getBytes(UTF_8))));
        String raw = client.executeJsonWithParameter(session,statement,values);
        if (raw==null || raw.length()>8*1024*1024) throw new IllegalStateException("NEBULA_RESULT_TOO_LARGE");
        var response = Codec.JSON.readTree(raw);
        var result = response.path("results").path(0);
        if (response.path("errors").size()!=1 || response.path("errors").path(0).path("code").asInt(-1)!=0
                || response.path("results").size()!=1 || result.path("errors").path("code").asInt(-1)!=0)
            throw new IllegalStateException("NEBULA_QUERY_FAILED");
        return result;
    }

    List<JsonNode> rows(String statement) throws Exception {
        return rows(run(statement));
    }

    static List<JsonNode> rows(JsonNode result) {
        if (!result.path("data").isArray()) throw new IllegalStateException("NEBULA_RESULT_INVALID");
        var rows = new ArrayList<JsonNode>();
        for (var entry : result.get("data")) {
            if (!entry.path("row").isArray() || entry.get("row").size()!=result.path("columns").size())
                throw new IllegalStateException("NEBULA_RESULT_INVALID");
            rows.add(entry.get("row"));
        }
        return rows;
    }

    void use(String space) throws Exception { run("USE "+quote(space)); }

    JsonNode space(String name) throws Exception {
        var row = rows("DESC SPACE "+quote(name)).getFirst();
        if (!name.equals(row.path(1).textValue()) || !row.path(0).isIntegralNumber())
            throw new IllegalStateException("NEBULA_RESULT_INVALID");
        return row;
    }

    List<String> names(String command) throws Exception {
        return rows(command).stream().map(row->row.get(0).textValue()).filter(GraphSession::valid).sorted().toList();
    }

    @Override public void close() {
        try { client.signout(session); } finally { client.close(); }
    }
}
