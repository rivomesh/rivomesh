package io.github.rivomesh;

import io.github.rivomesh.api.BrokerCa;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Set;

/** Shared mapping from JDBC TLS options to the binlog client's TLS requirements. */
public final class MysqlCaptureTls {
    private MysqlCaptureTls() {}

    public static String mode(String options) {
        if (options == null) return null;
        Set<String> modes = Set.of("sslmode", "usessl", "requiressl", "verifyservercertificate");
        var tls = new HashMap<String, String>();
        boolean managed = false;
        for (String pair : options.split("&")) {
            String[] item = pair.split("=", 2);
            String key = URLDecoder.decode(item[0], StandardCharsets.UTF_8).toLowerCase(Locale.ROOT);
            // Only version-pinned managed certificates are provisioned to both JDBC and binlog clients.
            if (key.equals("trustcertificatekeystoreurl") || key.equals("rivomeshca")) {
                String value = item.length == 2 ? URLDecoder.decode(item[1], StandardCharsets.UTF_8) : "";
                if (key.equals("rivomeshca")) value = BrokerCa.PREFIX + value;
                if (managed || !value.startsWith(BrokerCa.PREFIX) || !BrokerCa.valid(value))
                    throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED");
                managed = true;
                continue;
            }
            if (key.startsWith("trustcertificatekeystore") || key.startsWith("clientcertificatekeystore")
                    || Set.of("fallbacktosystemtruststore", "fallbacktosystemkeystore", "fipscompliantjsse").contains(key))
                throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED");
            if (!modes.contains(key)) continue;
            if (item.length != 2 || tls.putIfAbsent(key, URLDecoder.decode(item[1], StandardCharsets.UTF_8)) != null)
                throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_INVALID");
        }
        if (managed) {
            if (!tls.isEmpty() && !(tls.size() == 1 && "VERIFY_IDENTITY".equalsIgnoreCase(tls.get("sslmode"))))
                throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_INVALID");
            return "VERIFY_IDENTITY";
        }
        if (tls.isEmpty()) return null;
        if (tls.containsKey("sslmode")) {
            String mode = tls.get("sslmode").toUpperCase(Locale.ROOT);
            if (!Set.of("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY").contains(mode))
                throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_INVALID");
            return mode;
        }
        if (tls.values().stream().anyMatch(value -> !value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false")))
            throw new IllegalArgumentException("CONNECTION_MYSQL_CAPTURE_TLS_INVALID");
        if ("false".equalsIgnoreCase(tls.get("usessl"))) return "DISABLED";
        if ("true".equalsIgnoreCase(tls.get("verifyservercertificate"))) return "VERIFY_CA";
        if ("true".equalsIgnoreCase(tls.get("requiressl"))) return "REQUIRED";
        return "PREFERRED";
    }

}
