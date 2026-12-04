package io.github.rivomesh.cdc;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/** Auth and TLS configuration shared by the snapshot reader and the connection workspace. */
public final class MongoConnections {
    private MongoConnections() {}

    public static ConnectionString address(String endpoint) {
        var address = new ConnectionString(endpoint);
        if (address.getCredential() != null || address.getDatabase() == null || address.getDatabase().isBlank()
                || Boolean.TRUE.equals(address.getSslInvalidHostnameAllowed()))
            throw new IllegalArgumentException("MONGODB_CONNECTION_ENDPOINT_INVALID");
        int query = endpoint.indexOf('?');
        if (query >= 0) {
            String options = URLDecoder.decode(endpoint.substring(query + 1), StandardCharsets.UTF_8).toLowerCase(Locale.ROOT);
            if (options.matches(".*(?:^|[&;])(tlsinsecure|tlsallowinvalidhostnames|sslinvalidhostnameallowed)=true(?:$|[&;]).*"))
                throw new IllegalArgumentException("MONGODB_CONNECTION_ENDPOINT_INVALID");
        }
        return address;
    }

    public static MongoClient open(String endpoint, String username, String password, int timeoutMillis) {
        var address = address(endpoint);
        var builder = MongoClientSettings.builder().applyConnectionString(address)
                .applyToClusterSettings(options -> options.serverSelectionTimeout(Math.min(timeoutMillis, 5_000), TimeUnit.MILLISECONDS))
                .applyToSocketSettings(options -> options.connectTimeout(3_000, TimeUnit.MILLISECONDS)
                        .readTimeout(timeoutMillis, TimeUnit.MILLISECONDS));
        if (username != null && !username.isEmpty()) {
            if (password == null) throw new IllegalArgumentException("MONGODB_CONNECTION_CREDENTIAL_REQUIRED");
            String auth = address.getDatabase();
            int query = endpoint.indexOf('?');
            if (query >= 0) {
                boolean specified = false;
                for (String option : endpoint.substring(query + 1).split("[&;]")) {
                    if (!option.regionMatches(true, 0, "authSource=", 0, 11)) continue;
                    if (specified) throw new IllegalArgumentException("MONGODB_CONNECTION_ENDPOINT_INVALID");
                    auth = URLDecoder.decode(option.substring(11), StandardCharsets.UTF_8);
                    specified = true;
                }
            }
            builder.credential(MongoCredential.createCredential(username, auth, password.toCharArray()));
        }
        return MongoClients.create(builder.build());
    }

    public static boolean applicationCollection(String value) {
        return value != null && value.matches("[A-Za-z_][A-Za-z0-9_.-]{0,62}") && !value.startsWith("system.");
    }
}
