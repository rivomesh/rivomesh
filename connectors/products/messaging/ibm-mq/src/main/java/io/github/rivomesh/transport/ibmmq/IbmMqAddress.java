package io.github.rivomesh.transport.ibmmq;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Set;
import javax.naming.ldap.LdapName;

/** MQI connection settings. Credentials are supplied separately from the address. */
public record IbmMqAddress(String host, int port, String manager, String channel, String cipherSuite, String tlsPeerDn) {
    public static IbmMqAddress parse(String endpoint) {
        try {
            if (endpoint == null || endpoint.length() > 1024) throw new IllegalArgumentException();
            URI address = URI.create(endpoint);
            boolean tls = "ibmmqs".equals(address.getScheme());
            if ((!tls && !"ibmmq".equals(address.getScheme())) || address.getHost() == null
                    || address.getRawUserInfo() != null || address.getRawFragment() != null
                    || address.getPort() == 0 || address.getPort() > 65535
                    || !address.getRawPath().matches("/[A-Z][A-Z0-9._-]{0,47}/[A-Z][A-Z0-9._-]{0,19}"))
                throw new IllegalArgumentException();
            var path = address.getRawPath().substring(1).split("/");
            var parameters = new HashMap<String, String>();
            if (address.getRawQuery() != null) {
                for (String part : address.getRawQuery().split("&", -1)) {
                    var pair = part.split("=", 2);
                    if (pair.length != 2 || parameters.putIfAbsent(pair[0],
                            URLDecoder.decode(pair[1], StandardCharsets.UTF_8)) != null) throw new IllegalArgumentException();
                }
            }
            String cipher = parameters.get("cipherSuite"), peer = parameters.get("peerName");
            if (tls) {
                if (!parameters.keySet().equals(Set.of("cipherSuite", "peerName"))
                        || !cipher.matches("TLS_[A-Z0-9_]+") || peer.isBlank() || peer.length() > 512
                        || peer.chars().anyMatch(c -> c < 32 || c == 127 || c == '*' || c == '?')
                        || new LdapName(peer).getRdns().stream().noneMatch(rdn -> "CN".equalsIgnoreCase(rdn.getType())))
                    throw new IllegalArgumentException();
            } else if (!parameters.isEmpty()) throw new IllegalArgumentException();
            return new IbmMqAddress(address.getHost(), address.getPort() < 0 ? 1414 : address.getPort(),
                    path[0], path[1], cipher, peer);
        } catch (Exception invalid) {
            throw new IllegalArgumentException("IBM_MQ_ENDPOINT_INVALID");
        }
    }

    public String queueScope() {
        return "ibmmq://" + host.toLowerCase(Locale.ROOT) + ":" + port + "/" + manager;
    }

    public static void validateLogin(String endpoint, String username, String password) {
        parse(endpoint);
        if (username == null || username.isBlank() || username.length() > 128 || password == null || password.isEmpty())
            throw new IllegalArgumentException("IBM_MQ_CREDENTIALS_REQUIRED");
    }

    public static void validateQueue(String queue) {
        if (queue == null || !queue.matches("[A-Z][A-Z0-9._-]{0,47}") || queue.startsWith("SYSTEM."))
            throw new IllegalArgumentException("IBM_MQ_QUEUE_REQUIRED");
    }
}
