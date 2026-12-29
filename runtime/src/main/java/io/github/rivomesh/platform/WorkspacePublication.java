package io.github.rivomesh.platform;

import java.io.IOException;
import java.util.UUID;

/**
 * Single-owner publication of a server-issued approval. The digest binds the tenant, connection revision,
 * destination and message. Caller must reserve exclusive ownership of the store and check PUBLISH separately.
 * A pending claim is permanently ambiguous. There is no automatic resend after an exception or restart.
 */
final class WorkspacePublication {
    private WorkspacePublication() {}

    interface Send { long publish() throws Exception; }
    record Receipt(String digest, Long position) {
        boolean confirmed() { return position != null; }
    }

    static Receipt once(WorkspaceWriteStore store, UUID approval, String digest, Runnable authorize, Send send)
            throws IOException {
        if (approval == null || digest == null || !digest.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
        String key = "publish-"+approval;
        Receipt pending = new Receipt(digest,null);
        synchronized (store) {
            authorize.run();
            var existing = store.read(key,Receipt.class);
            if (existing != null) {
                if (!digest.equals(existing.digest())) throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
                return existing;
            }
            store.put(key,pending);
        }
        authorize.run();
        long position;
        try {
            position = send.publish();
        } catch (Exception uncertain) {
            if (uncertain instanceof InterruptedException) Thread.currentThread().interrupt();
            return pending;
        }
        if (position<0) return pending;
        var confirmed = new Receipt(digest,position);
        synchronized (store) {
            store.put(key,confirmed);
        }
        return confirmed;
    }
}
