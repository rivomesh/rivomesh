package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** Keep the archive generation separate for nodes with strict legacy connection decoding.
 * Legacy grant fields are decoded for compatibility and never authorize operations. */
final class WorkspaceClusterAccess {
    private static final String PREFIX = "connection-workspace/";
    private record Stored(String envelopeDigest, WorkspaceReadAccess grant) {}

    static RatisControlStore.Change change(RatisControlStore store, ControlCipher cipher,
            String id, String envelope, WorkspaceReadAccess grant) throws IOException {
        String key = PREFIX + id;
        var prior = store.value(key);
        String body = Model.JSON.writeValueAsString(new Stored(Codec.sha256(envelope), grant));
        return new RatisControlStore.Change(key, prior.revision(), cipher.seal(key, body));
    }

    static ConnectionRegistry.Definition attach(ConnectionRegistry.Definition row, String envelope,
            ControlCipher cipher, String value) throws IOException {
        if (value == null) return row; // Also accepts intermediate builds with inline grants.
        var stored = Model.JSON.readValue(cipher.open(PREFIX + row.id(), value), Stored.class);
        String digest = Codec.sha256(envelope);
        var grant = stored.grant();
        // A rebind gets a new revision and starts with an empty access version.
        if (!row.revision().equals(grant.binding())) return row.withWorkspaceAccess(null);
        if (!digest.equals(stored.envelopeDigest())) {
            grant = new WorkspaceReadAccess(grant.tenant(), row.revision(), grant.capability(),
                    digest, "system", row.updatedAt(), false);
        }
        return row.withWorkspaceAccess(grant);
    }

    static String read(RatisControlStore store, String id) throws IOException {
        var value = store.value(PREFIX + id);
        return value.revision() == 0 ? null : value.value();
    }

    // Read one range per page, not one consensus request per connection.
    static Map<String,String> page(RatisControlStore store, String after, String last, int limit) throws IOException {
        var values = new HashMap<String,String>();
        String cursor = after.isEmpty() ? "" : PREFIX + after;
        while (true) {
            var items = store.scan(PREFIX, cursor, limit);
            for (var item : items) {
                String id = item.key().substring(PREFIX.length());
                if (id.compareTo(last)>0) return values;
                values.put(id, item.value().value());
            }
            if (items.size()<limit || items.getLast().key().equals(PREFIX + last)) return values;
            cursor = items.getLast().key();
        }
    }

    private WorkspaceClusterAccess() {}
}
