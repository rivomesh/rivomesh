package io.github.rivomesh.platform;

import java.util.HashMap;
import java.util.Map;

/** Local admission counts actual database work, including a worker still closing after an HTTP timeout. */
final class TenantInFlight {
    private record Key(String tenant,TenantDirectory.Quota quota) {}
    private final Map<Key,Integer> active = new HashMap<>();

    private record Resource(String tenant, String connection) {}
    private final Map<Resource,Integer> readers = new HashMap<>();

    // Hold both reservations through worker shutdown, even after the requesting thread times out.
    synchronized Permit query(String tenant, String connection, Permit configured) {
        String owner = tenant == null ? "@platform" : tenant;
        var group = new Resource(owner,null);
        var key = new Resource(owner,java.util.Objects.requireNonNull(connection));
        int total = readers.getOrDefault(group,0), used = readers.getOrDefault(key,0);
        if (total >= 4 || used >= 2) {
            if (configured != null) configured.close();
            throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        }
        readers.put(group,total+1);
        readers.put(key,used+1);
        return new Permit(() -> {
            synchronized (this) {
                for (var resource : java.util.List.of(group,key))
                    readers.compute(resource,(ignored,n) -> n==1 ? null : n-1);
            }
            if (configured != null) configured.close();
        });
    }

    synchronized int queryCount(String tenant) {
        return readers.getOrDefault(new Resource(tenant,null),0);
    }

    synchronized boolean busy(String tenant) {
        return active.keySet().stream().anyMatch(key -> key.tenant().equals(tenant));
    }

    synchronized Permit reserve(String tenant,TenantDirectory.Quota quota,Long limit) {
        var key = new Key(tenant,quota);
        int used = active.getOrDefault(key,0);
        // Workspace changes participate in draining without consuming a read or probe slot.
        if (quota != null) quota.check(limit,used+1L);
        active.put(key,used+1);
        return new Permit(() -> release(key));
    }

    private synchronized void release(Key key) {
        active.compute(key,(ignored,count) -> count == 1 ? null : count-1);
    }

    static final class Permit implements AutoCloseable {
        private Runnable release;

        private Permit(Runnable release) { this.release = release; }

        // If cancellation won before dispatch, the late worker must never open a connection.
        synchronized Permit transfer() {
            if (release == null) throw new IllegalStateException("TENANT_REQUEST_CLOSED");
            var worker = new Permit(release);
            release = null;
            return worker;
        }

        @Override public synchronized void close() {
            if (release != null) {
                release.run();
                release = null;
            }
        }
    }
}
