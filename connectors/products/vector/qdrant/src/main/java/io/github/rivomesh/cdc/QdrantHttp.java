package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;

import java.math.BigInteger;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class QdrantHttp {
    public static final int MAX_DIMENSIONS = 4096;
    private final ConnectorHttp http;

    public record Collection(int size, String identity, String owner, @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) String layout) {
        QdrantLayout shape() throws Exception { return layout==null?new QdrantLayout(size,List.of(),List.of()):Codec.JSON.readValue(layout,QdrantLayout.class); }
    }

    public QdrantHttp(String endpoint, String credential) {
        http = new ConnectorHttp(address(endpoint), "api-key", credential == null || credential.isBlank() ? null : credential, "QDRANT");
    }

    public static URI address(String endpoint) {
        return ConnectorHttp.origin(endpoint, "QDRANT_ENDPOINT_INVALID");
    }

    public static boolean business(String name) {
        return name != null && name.matches("[a-zA-Z][a-zA-Z0-9_-]{0,62}") && !name.startsWith("rivo_qd_");
    }

    public String version() throws Exception {
        var root = raw("GET", "/", null, 200);
        if (!"qdrant - vector search engine".equals(root.path("title").asText())
                || !root.path("version").asText().matches("1\\.16\\.[0-9]+"))
            throw failure("QDRANT_116_REQUIRED", false);
        var cluster = json("GET", "/cluster", null);
        if (!"disabled".equals(cluster.path("status").asText()))
            throw failure("QDRANT_STANDALONE_REQUIRED", false);
        return root.path("version").asText();
    }

    public List<String> collections(boolean includeAliases) throws Exception {
        var names = new java.util.TreeSet<String>();
        for (var entry : json("GET", "/collections", null).path("collections")) {
            String name = entry.path("name").asText();
            if (business(name)) names.add(name);
        }
        if (includeAliases) for (var entry : json("GET", "/aliases", null).path("aliases")) {
            String name = entry.path("alias_name").asText();
            if (business(name)) names.add(name);
        }
        return List.copyOf(names);
    }

    public Collection collection(String name) throws Exception {
        JsonNode result = raw("GET", "/collections/" + name, null, 200, 404);
        if (!"ok".equals(result.path("status").asText())) {
            if (result.path("status").has("error")) return null;
            throw failure("QDRANT_RESPONSE_INVALID", false);
        }
        var config = result.path("result").path("config");
        var params = config.path("params");
        var metadata = config.path("metadata");
        QdrantLayout layout;
        try { layout = QdrantLayout.parse(params); }
        catch (IllegalArgumentException ex) { throw failure("QDRANT_DENSE_DOT_COLLECTION_REQUIRED", false); }
        return new Collection(layout.size(), metadata.path("rivomesh_identity").asText(null),
                metadata.path("rivomesh_owner").asText(null),layout.dense().isEmpty()?null:Codec.encode(layout));
    }

    public JsonNode json(String method, String path, Object body) throws Exception {
        var result = raw(method, path, body, 200, 201);
        if (!"ok".equals(result.path("status").asText()) || !result.has("result"))
            throw failure("QDRANT_RESPONSE_INVALID", false);
        return result.get("result");
    }

    public JsonNode raw(String method, String path, Object body, int... status) throws Exception {
        return http.send(method, path, body == null ? null : Codec.encode(body), "application/json", status).body();
    }

    public JsonNode scroll(String collection, int limit, JsonNode offset) throws Exception {
        var query = Codec.JSON.createObjectNode().put("limit", limit).put("with_payload", true).put("with_vector", true);
        if (offset != null) query.set("offset", offset);
        var page = json("POST", "/collections/" + collection + "/points/scroll", query);
        if (!page.path("points").isArray()) throw failure("QDRANT_RESPONSE_INVALID", false);
        return page;
    }

    public long count(String collection) throws Exception {
        long count = json("POST", "/collections/" + collection + "/points/count", Map.of("exact", true)).path("count").asLong(-1);
        if (count < 0) throw failure("QDRANT_RESPONSE_INVALID", false);
        return count;
    }

    public static JsonNode pointId(String text) {
        if (text != null && text.matches("[0-9]{1,20}")) {
            var integer = new BigInteger(text);
            if (integer.bitLength() <= 64 && integer.toString().equals(text)) return Codec.JSON.getNodeFactory().numberNode(integer);
        }
        if (text != null && text.matches("[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}"))
            return Codec.JSON.getNodeFactory().textNode(text);
        throw new IllegalArgumentException("QDRANT_POINT_ID_INVALID");
    }

    public static void verifyVector(JsonNode vector, int size) {
        if (!vector.isArray() || vector.size() != size)
            throw new IllegalArgumentException("QDRANT_VECTOR_DIMENSION_MISMATCH");
        for (var value : vector) if (!value.isNumber() || !Float.isFinite(value.floatValue()))
            throw new IllegalArgumentException("QDRANT_VECTOR_VALUE_INVALID");
    }

    public static SyncFailure failure(String code, boolean retryable) {
        return new SyncFailure(code, "QDRANT_HTTP", retryable, code, null, null, 0, null);
    }
}
