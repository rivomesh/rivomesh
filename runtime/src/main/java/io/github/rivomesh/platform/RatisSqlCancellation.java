package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Only cancellation requests write to Raft. The executor samples a local hint while the statement runs. */
final class RatisSqlCancellation {
    private record Signal(String hash, String nonce, long expires, boolean acknowledged) {}
    private final RatisControlStore store;
    private final String hash, key;

    RatisSqlCancellation(RatisControlStore store, String identity, String tenant, String connection, String execution) {
        this.store = store;
        hash = AuditStore.hash(String.join("\n",identity,tenant,connection,execution));
        // Bound retained keys. A collision may reject a concurrent request but cannot cancel another statement.
        key = "workspace/cancellations/" + hash.substring(0,3);
    }

    Thread watch(NativeSqlWorkspace.Cancellation cancellation) throws IOException {
        // Ignore all requests committed before this execution, even if a browser reuses its ID.
        long initial = store.value(key).revision();
        return Thread.startVirtualThread(() -> {
            long observed = initial;
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.sleep(120);
                    var hint = store.appliedValueHint(key);
                    if (hint.revision() <= observed) continue;
                    observed = hint.revision();
                    var signal = Model.JSON.readValue(hint.value(),Signal.class);
                    if (!hash.equals(signal.hash()) || signal.acknowledged()
                            || signal.expires() <= System.currentTimeMillis()) continue;
                    cancellation.request();
                    update(observed,new Signal(hash,signal.nonce(),signal.expires(),true));
                    return;
                }
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            } catch (SQLException | IOException unavailable) {
                // Without a confirmed acknowledgement the caller reports an unavailable cancellation.
            }
        });
    }

    boolean request() throws IOException, InterruptedException {
        var before = store.value(key);
        if (before.revision() > 0) {
            var prior = Model.JSON.readValue(before.value(),Signal.class);
            if (!prior.acknowledged() && prior.expires() > System.currentTimeMillis()) throw unavailable();
        }
        String nonce = UUID.randomUUID().toString();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        if (!update(before.revision(),new Signal(hash,nonce,System.currentTimeMillis()+2500,false))) throw unavailable();
        while (System.nanoTime() < until) {
            Thread.sleep(80);
            var hint = store.appliedValueHint(key);
            if (hint.revision() <= before.revision()) continue;
            var signal = Model.JSON.readValue(hint.value(),Signal.class);
            if (!nonce.equals(signal.nonce())) throw unavailable();
            if (signal.acknowledged()) return true;
        }
        throw unavailable();
    }

    private boolean update(long revision,Signal signal) throws IOException {
        var mutation = new RatisControlStore.Mutation(UUID.randomUUID(),key,revision,Model.JSON.writeValueAsString(signal));
        return store.mutate(mutation).status() == RatisControlStore.Status.APPLIED;
    }

    private static TaskService.Conflict unavailable() {
        return new TaskService.Conflict("SQL_WORKSPACE_CANCEL_UNAVAILABLE");
    }
}
