package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider.LegacyFlat.CompatibleCapture;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MysqlVariantProfile;

import java.net.URI;
import java.util.List;
import java.util.Map;

/** Uses the base capture protocol for V1 variants qualified for binary-log capture. */
record MysqlCompatibleCapture(String product) implements CompatibleCapture {
    @Override public String providerProduct() { return "MYSQL"; }

    @Override public JsonNode project(JsonNode source) {
        var profile = MysqlVariantProfile.rules(product);
        URI address = URI.create(source.path("jdbc").path("url").textValue().substring(5));
        if (address.getHost() == null || address.getUserInfo() != null || address.getFragment() != null)
            throw new IllegalArgumentException(profile.captureAddressError());
        String options = address.getRawQuery();
        String tls = MysqlCaptureTls.mode(options);
        var capture = Codec.JSON.createObjectNode()
                .put("type", product)
                .put("host", address.getHost())
                .put("port", address.getPort() < 0 ? 3306 : address.getPort())
                .put("topology", "ASYNC")
                .put("expectedVersion", profile.captureVersion())
                .put("jdbcOptions", options == null ? "" : options)
                .put("sslMode", tls == null ? "PREFERRED" : tls);
        for (String field : List.of("username", "password", "clusterId", "serverId", "healthCheckMillis", "binlogIdleTimeoutMillis"))
            capture.set(field, source.get(field));
        return capture;
    }

    @Override public Map<String, Object> identity(JsonNode source) {
        return Map.of("captureProtocol", "MYSQL_GTID", "captureServerId", source.path("serverId").asLong());
    }
}
