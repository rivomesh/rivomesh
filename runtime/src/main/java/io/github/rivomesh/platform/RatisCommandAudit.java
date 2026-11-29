package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Hash-chain records committed atomically with shared task command transitions. */
final class RatisCommandAudit {
    private static final String HEAD_KEY = "audit/commands/head";
    private static final String EVENTS = "audit/commands/events/";
    private final RatisControlStore store;
    private final String identity;

    record Head(long sequence, String hash) {}
    record Event(String previous, String hash, String payload) {}

    RatisCommandAudit(RatisControlStore store, String clusterId) {
        this.store = store;
        identity = "ratis:" + clusterId;
    }

    List<Change> append(AuditStore.Event event) throws IOException {
        var value = store.value(HEAD_KEY);
        var prior = head(value);
        event.sequence = Math.addExact(prior.sequence(), 1);
        String payload = Model.JSON.writeValueAsString(event);
        String hash = AuditStore.chain(event.sequence, prior.hash(), payload);
        var head = new Head(event.sequence, hash);
        var saved = new Event(prior.hash(), hash, payload);
        return List.of(new Change(HEAD_KEY, value.revision(), Model.JSON.writeValueAsString(head)),
                new Change(key(event.sequence), 0, Model.JSON.writeValueAsString(saved)));
    }

    Map<String, Object> page(long after, long through, int limit) throws IOException {
        var head = head(store.value(HEAD_KEY));
        long end = through == 0 ? head.sequence() : through;
        if (after < 0 || end > head.sequence() || after > end || limit < 1 || limit > 1000) {
            throw new TaskService.Conflict("AUDIT_HISTORY_CHANGED");
        }
        String previous = hash(after), first = previous;
        String endHash = end == head.sequence() ? head.hash() : hash(end);
        var rows = new ArrayList<Map<String, Object>>();
        long next = after;
        while (next < end && rows.size() < limit) {
            int count = (int) Math.min(Math.min(50, limit - rows.size()), end - next);
            var page = store.scan(EVENTS, next == 0 ? "" : key(next), count);
            if (page.size() != count) throw new IOException("AUDIT_CHAIN_INVALID");
            for (var item : page) {
                next++;
                Event event = event(item.value(), next);
                if (!item.key().equals(key(next)) || !previous.equals(event.previous())) {
                    throw new IOException("AUDIT_CHAIN_INVALID");
                }
                Map<String, Object> row = Model.JSON.readValue(event.payload(), new com.fasterxml.jackson.core.type.TypeReference<>() {});
                row.put("previousHash", previous);
                row.put("hash", event.hash());
                rows.add(row);
                previous = event.hash();
            }
        }
        if (next == end && !previous.equals(endHash)) throw new IOException("AUDIT_CHAIN_INVALID");
        var result = new LinkedHashMap<String, Object>();
        result.put("storeId", identity);
        result.put("after", after);
        result.put("through", end);
        result.put("throughHash", endHash);
        result.put("next", next == end ? null : next);
        result.put("anchorSequence", 0);
        result.put("anchorHash", AuditStore.ZERO);
        result.put("previousHash", first);
        result.put("lastSequence", head.sequence());
        result.put("lastHash", head.hash());
        result.put("events", rows);
        return result;
    }

    private String hash(long sequence) throws IOException {
        return sequence == 0 ? AuditStore.ZERO : event(store.value(key(sequence)), sequence).hash();
    }

    private static Head head(Value value) throws IOException {
        if (value.revision() == 0) return new Head(0, AuditStore.ZERO);
        var head = Model.JSON.readValue(value.value(), Head.class);
        if (head.sequence() < 1 || !head.hash().matches("[a-f0-9]{64}")) throw new IOException("AUDIT_CHAIN_INVALID");
        return head;
    }

    private static Event event(Value value, long sequence) throws IOException {
        if (value.revision() == 0) throw new IOException("AUDIT_CHAIN_INVALID");
        var record = Model.JSON.readValue(value.value(), Event.class);
        if (!AuditStore.chain(sequence, record.previous(), record.payload()).equals(record.hash())) {
            throw new IOException("AUDIT_CHAIN_INVALID");
        }
        var event = Model.JSON.readValue(record.payload(), AuditStore.Event.class);
        if (event.sequence != sequence || event.version != 1) throw new IOException("AUDIT_CHAIN_INVALID");
        return record;
    }

    private static String key(long sequence) {
        return EVENTS + String.format(Locale.ROOT, "%020d", sequence);
    }
}
