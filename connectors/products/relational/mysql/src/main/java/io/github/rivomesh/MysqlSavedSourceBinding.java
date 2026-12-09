package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.DatabaseSourceProvider.SavedSourceBinding;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;

/** MySQL endpoint and topology rules for saved V1 source connections. */
final class MysqlSavedSourceBinding implements SavedSourceBinding {
    @Override public String versionPattern() {
        return "[1-9][0-9]{0,2}[.](?:0|[1-9][0-9]{0,2})(?:[.](?:0|[1-9][0-9]{0,3}))?";
    }

    @Override public boolean sameEndpoint(JsonNode saved, JsonNode resolved, JsonNode defaults) {
        if ((!saved.path("nodes").isEmpty() || !resolved.path("nodes").isEmpty())
                && (!sameOption(saved.path("nodes"), resolved.path("nodes"))
                    || !sameOption(saved.path("topology"), resolved.path("topology")))) return false;
        return saved.path("host").asText(defaults.path("host").asText())
                .equalsIgnoreCase(resolved.path("host").asText(defaults.path("host").asText()))
                && saved.path("port").asInt(defaults.path("port").asInt())
                    == resolved.path("port").asInt(defaults.path("port").asInt())
                && saved.path("jdbcOptions").asText(defaults.path("jdbcOptions").asText())
                    .equals(resolved.path("jdbcOptions").asText(defaults.path("jdbcOptions").asText()))
                && saved.path("sslMode").asText(defaults.path("sslMode").asText())
                    .equals(resolved.path("sslMode").asText(defaults.path("sslMode").asText()));
    }

    private static boolean sameOption(JsonNode saved, JsonNode resolved) {
        return saved.equals(resolved) || !saved.isContainerNode() && !resolved.isContainerNode()
                && saved.asText("").equals(resolved.asText(""));
    }

    @Override public Members members(JsonNode requested) {
        if (requested.isNull()) return null;
        JsonNode members = requested.path("additionalMembers");
        if (!requested.isObject() || requested.size() != 1 || !members.isArray()
                || members.isEmpty() || members.size() > 19)
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        var distinct = new LinkedHashSet<String>();
        for (JsonNode member : members) {
            if (!member.isTextual() || !distinct.add(groupMember(member.textValue())))
                throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        }
        return new Members(List.copyOf(distinct));
    }

    private static String groupMember(String member) {
        URI address;
        try { address = URI.create("mysql://" + member); }
        catch (IllegalArgumentException failure) { throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID"); }
        if (address.getHost() == null || address.getPort() < 1 || address.getPort() > 65535
                || address.getUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || !address.getRawPath().isEmpty())
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        return address.getHost().toLowerCase(Locale.ROOT) + ":" + address.getPort();
    }

    @Override public void validateEndpoint(String endpoint, Members members) {
        if (members == null) return;
        URI primary;
        try {
            primary = URI.create(endpoint.substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        }
        int port = primary.getPort() == -1 ? 3306 : primary.getPort();
        if (primary.getHost() == null || primary.getUserInfo() != null || primary.getRawFragment() != null
                || members.additionalMembers().contains(groupMember(primary.getHost() + ":" + port)))
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
    }

    @Override public void bind(ObjectNode source, JsonNode defaults, String endpoint, Members group, boolean existing) {
        URI address;
        try {
            address = URI.create(endpoint.substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw invalid();
        }
        if (address.getHost() == null || address.getUserInfo() != null || address.getFragment() != null) throw invalid();
        int port = address.getPort() == -1 ? 3306 : address.getPort();
        String mode;
        try {
            mode = MysqlCaptureTls.mode(address.getRawQuery());
        } catch (IllegalArgumentException invalidTls) {
            if ("CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED".equals(invalidTls.getMessage()))
                throw new Conflict(invalidTls.getMessage());
            throw invalidTls;
        }
        JsonNode nodes = source.path("nodes");
        boolean requestedGroup = "GROUP_REPLICATION".equals(source.path("topology").asText());
        if (group == null && requestedGroup)
            throw new Conflict("CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED");
        if (existing) {
            if (group == null) requireSameEndpoint(source, defaults, nodes, address, port);
            else requireSameGroup(source, nodes, address, port, group);
            if (mode != null && !mode.equals(source.path("sslMode").asText(defaults.path("sslMode").asText())))
                throw new Conflict("CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH");
        } else {
            if (!nodes.isEmpty()) throw new Conflict("CONNECTION_TASK_INLINE_ENDPOINT");
            source.put("host", address.getHost());
            source.put("port", port);
            if (address.getRawQuery() != null) source.put("jdbcOptions", address.getRawQuery());
            if (mode != null) source.put("sslMode", mode);
            if (group != null) {
                source.put("topology", "GROUP_REPLICATION");
                var destinations = source.putArray("nodes");
                destinations.addObject().put("host", address.getHost()).put("port", port);
                for (String member : group.additionalMembers()) {
                    URI addressOfMember = URI.create("mysql://" + member);
                    destinations.addObject().put("host", addressOfMember.getHost()).put("port", addressOfMember.getPort());
                }
            }
        }
    }

    private static void requireSameGroup(ObjectNode source, JsonNode nodes, URI address, int port, Members group) {
        if (!source.path("topology").asText().equals("GROUP_REPLICATION") || !nodes.isArray()
                || nodes.size() != group.additionalMembers().size() + 1)
            throw new Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
        var recorded = new ArrayList<String>();
        for (JsonNode node : nodes)
            recorded.add(groupMember(node.path("host").asText() + ":" + node.path("port").asInt(3306)));
        if (!recorded.getFirst().equals(groupMember(address.getHost() + ":" + port))
                || !recorded.subList(1, recorded.size()).equals(group.additionalMembers())
                || address.getRawQuery() != null && !address.getRawQuery().equals(source.path("jdbcOptions").asText()))
            throw new Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
    }

    private static void requireSameEndpoint(ObjectNode source, JsonNode defaults, JsonNode nodes, URI address, int port) {
        JsonNode active = source;
        if (!nodes.isEmpty()) {
            if (!nodes.isArray() || nodes.size() != 1)
                throw new Conflict("CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED");
            active = nodes.get(0);
            if (!active.isObject()) throw invalid();
        }
        String host = active == source && !active.has("host") ? defaults.path("host").textValue() : active.path("host").textValue();
        int activePort = active.has("port") ? active.path("port").asInt() : defaults.path("port").asInt();
        String options = source.has("jdbcOptions") ? source.path("jdbcOptions").textValue() : defaults.path("jdbcOptions").textValue();
        if (!address.getHost().equalsIgnoreCase(host) || port != activePort
                || address.getRawQuery() != null && !address.getRawQuery().equals(options)) {
            throw new Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_BINDING_INVALID");
    }
}
