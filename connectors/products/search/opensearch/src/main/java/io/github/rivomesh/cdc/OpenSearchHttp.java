package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Bounded native OpenSearch requests. Credentials stay on the configured origin. */
public final class OpenSearchHttp {
    private final ConnectorHttp http;
    private final boolean elastic;

    public record Cluster(String uuid, String version) { }
    public record Result(int status, JsonNode body) { }

    public OpenSearchHttp(String endpoint, String username, String password) {
        this(endpoint,username,password,false);
    }

    public OpenSearchHttp(String endpoint, String username, String password, boolean elastic) {
        this.elastic = elastic;
        URI origin = address(endpoint);
        String auth = username == null || username.isEmpty() ? null : "Basic " + Base64.getEncoder()
                .encodeToString((username + ":" + (password == null ? "" : password)).getBytes(StandardCharsets.UTF_8));
        http = new ConnectorHttp(origin, "Authorization", auth, elastic ? "ELASTICSEARCH" : "OPENSEARCH");
    }

    public static URI address(String endpoint) {
        try {
            var uri = URI.create(endpoint);
            if (Set.of("https", "http").contains(uri.getScheme()) && uri.getHost() != null && uri.getPort() != 0
                    && uri.getPort() <= 65535 && uri.getUserInfo() == null && uri.getQuery() == null && uri.getFragment() == null
                    && Set.of("", "/").contains(uri.getRawPath())) return URI.create(uri.getScheme() + "://" + uri.getRawAuthority());
        } catch (RuntimeException invalid) { /* Report only the safe code. */ }
        throw new IllegalArgumentException("OPENSEARCH_ENDPOINT_INVALID");
    }

    public static boolean index(String name) {
        return name != null && name.matches("[a-z][a-z0-9_-]{0,62}") && !name.startsWith("rivo-os-");
    }

    public void checkWorkspace() throws Exception {
        if (!elastic) {
            cluster();
            return;
        }
        var root = json("GET", "/", null);
        var version = root.path("version");
        if (!version.path("number").asText().matches("[78]\\.[0-9]+\\.[0-9]+")
                || !Set.of("default", "oss").contains(version.path("build_flavor").asText())
                || version.hasNonNull("distribution")
                || !root.path("cluster_uuid").asText().matches("[A-Za-z0-9_-]{20,32}"))
            throw failure("ELASTICSEARCH_WORKSPACE_VERSION_REQUIRED", false);
    }

    public Cluster cluster() throws Exception {
        var root = json("GET", "/", null);
        String version = root.path("version").path("number").asText();
        String uuid = root.path("cluster_uuid").asText();
        boolean supported = elastic
                ? version.matches("8\\.17\\.[0-9]+") && "default".equals(root.at("/version/build_flavor").asText())
                    && !root.at("/version/distribution").isTextual()
                : "opensearch".equals(root.at("/version/distribution").asText()) && version.matches("2\\.19\\.[0-9]+");
        if (!supported || !uuid.matches("[A-Za-z0-9_-]{20,32}"))
            throw failure(elastic ? "ELASTICSEARCH_817_REQUIRED" : "OPENSEARCH_219_REQUIRED", false);
        return new Cluster(uuid, version);
    }

    public JsonNode json(String method, String path, Object body) throws Exception {
        return request(method, path, body, 200, 201).body();
    }

    public Result request(String method, String path, Object body, int... accepted) throws Exception {
        var result = http.send(method, path, body == null ? null : Codec.encode(body), "application/json", accepted);
        return new Result(result.status(), result.body());
    }

    public JsonNode bulk(String path, String ndjson) throws Exception {
        return http.send("POST", path, ndjson, "application/x-ndjson", 200).body();
    }

    public static void completeSearch(JsonNode page) throws SyncFailure {
        if (!page.path("_shards").path("failed").isIntegralNumber() || page.path("_shards").path("failed").asInt() != 0
                || page.path("timed_out").asBoolean() || !page.path("hits").path("hits").isArray())
            throw failure("OPENSEARCH_SEARCH_INCOMPLETE", true);
    }

    public List<String> indices(boolean includeAliases) throws Exception {
        var names = json("GET", "/_cat/indices?format=json&h=index&expand_wildcards=open", null);
        if (!names.isArray()) throw failure("OPENSEARCH_RESPONSE_INVALID", false);
        // Include public aliases of sealed exports while keeping private indexes and receipts out of the workspace.
        var aliases = includeAliases ? json("GET", "/_cat/aliases?format=json&h=alias", null) : Codec.JSON.createArrayNode();
        if (!aliases.isArray()) throw failure("OPENSEARCH_RESPONSE_INVALID", false);
        var result = new java.util.TreeSet<String>();
        for (var entry : names) if (index(entry.path("index").asText())) result.add(entry.path("index").asText());
        for (var entry : aliases) if (index(entry.path("alias").asText())) result.add(entry.path("alias").asText());
        return List.copyOf(result);
    }

    public JsonNode search(String index, int limit) throws Exception {
        return search(index,limit,0,Map.of("match_all",Map.of()));
    }

    JsonNode search(String index, int limit, int from, Map<String,?> query) throws Exception {
        return search(index,limit,from,query,List.of("_doc"));
    }

    JsonNode search(String index,int limit,int from,Map<String,?> query,List<?> sort) throws Exception {
        if (!index(index)) throw new IllegalArgumentException("OPENSEARCH_INDEX_INVALID");
        var result = json("POST", "/" + index + "/_search?allow_partial_search_results=false",
                Map.of("size", limit, "from", from, "sort", sort, "query", query,
                        "timeout", "3s", "track_total_hits", false));
        completeSearch(result);
        return result.path("hits").path("hits");
    }

    public static SyncFailure failure(String code, boolean retryable) {
        return new SyncFailure(code, "OPENSEARCH_HTTP", retryable, code, null, null, 0, null);
    }

}
