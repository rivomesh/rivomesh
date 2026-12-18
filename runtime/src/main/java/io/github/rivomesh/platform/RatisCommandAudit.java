package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Hash-chain records committed atomically with shared task command transitions. */
final class RatisCommandAudit {
    private static final String HEAD_KEY = "audit/commands/head";
    private static final String EVENTS = "audit/commands/events/";
    private final RatisControlStore store;
    private final String identity;
    private final NavigableSet<AuditSearch.Position> positions = new TreeSet<>();
    private final Map<String,NavigableSet<AuditSearch.Position>> workspaceIndex = new java.util.HashMap<>();
    private Head indexed = new Head(0, AuditStore.ZERO);
    private AuditProjection.Anchor accountAnchor;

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

    WorkspaceSqlDetail.Origin workspaceSqlOrigin(long sequence, AuditProjection scope) throws IOException {
        if (sequence < 1) throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
        var value = store.value(key(sequence));
        if (value.revision() == 0) return null;
        var recorded = Model.JSON.readValue(event(value, sequence).payload(), AuditStore.Event.class);
        if (!AuditStore.workspaceDetailEvent(recorded) || recorded.originNodeId == null) return null;
        if (scope != null && !scope.includes(Model.JSON.convertValue(recorded,
                new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>() {}))) return null;
        return new WorkspaceSqlDetail.Origin(recorded.id, recorded.originNodeId, recorded.originStoreId,
                recorded.originSequence, recorded.originHash);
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

    synchronized Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters) throws Exception {
        return auditTimeline(before,limit,filters,null);
    }

    synchronized Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters,
                                                  AuditProjection scope) throws Exception {
        var current = refreshIndex();
        if (scope != null && (accountAnchor == null || !accountAnchor.equals(scope.anchor())))
            throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");
        var history = new AuditSearch.History(identity, 0, current.sequence(), null);
        return AuditSearch.dateOrder(history, this::byTime, before, limit, filters,scope);
    }

    synchronized List<AuditStore.WorkspaceEntry> workspaceHistory(String scope,
            Map<String,AuditStore.WorkspaceEntry> local) throws IOException {
        refreshIndex();
        // A locally committed event can still be waiting for replication. Merge by immutable event ID.
        var recent = new LinkedHashMap<>(local);
        var index = workspaceIndex.get(scope);
        if (index != null) for (var position : index.descendingSet()) {
            var saved = verifiedEvent(position.sequence());
            var row = Model.JSON.readValue(saved.payload(),AuditStore.Event.class);
            if (!scope.equals(row.operationHash) || !AuditStore.workspaceExecution(row))
                throw new IOException("AUDIT_WORKSPACE_INDEX_INVALID");
            recent.put(row.id,AuditStore.historyEntry(row));
        }
        return recent.values().stream().sorted(java.util.Comparator.comparing(
                (AuditStore.WorkspaceEntry e) -> java.time.Instant.parse(e.at())).reversed()).limit(20).toList();
    }

    private Head refreshIndex() throws IOException {
        var current = head(store.value(HEAD_KEY));
        while (indexed.sequence() < current.sequence()) {
            // Read and validate contiguous chain windows to update the in-memory time index.
            var window = page(indexed.sequence(), current.sequence(), 200);
            if (!indexed.hash().equals(window.get("previousHash"))) throw new IOException("AUDIT_CHAIN_INVALID");
            for (Object value : (List<?>)window.get("events")) {
                var row = (Map<?,?>)value;
                long sequence = ((Number)row.get("sequence")).longValue();
                if ("ACCOUNT_COMMITTED".equals(row.get("kind")) && row.get("originNodeId") == null
                        && row.get("accessVersion") instanceof Number version && version.longValue() > 0) {
                    accountAnchor = new AuditProjection.Anchor((String)row.get("accessIdentity"),version.longValue(),
                            (String)row.get("accessRevision"));
                }
                var position = new AuditSearch.Position(java.time.Instant.parse(row.get("at").toString()), sequence);
                positions.add(position);
                if (row.get("sql") != null && row.get("operationHash") instanceof String scope) {
                    var index = workspaceIndex.computeIfAbsent(scope, ignored -> new TreeSet<>());
                    index.add(position);
                    if (index.size() > 20) index.pollFirst();
                }
                indexed = new Head(sequence, row.get("hash").toString());
            }
        }
        if (!indexed.equals(current)) throw new IOException("AUDIT_CHAIN_INVALID");
        return current;
    }

    private Event verifiedEvent(long sequence) throws IOException {
        String key = key(sequence);
        var applied = store.appliedValueHint(key);
        return event(applied.revision() == 0 ? store.value(key) : applied, sequence);
    }

    private List<AuditSearch.EventRow> byTime(long through, AuditSearch.Position before, int limit) throws IOException {
        var ordered = before == null ? positions : positions.headSet(before, false);
        var rows = new ArrayList<AuditSearch.EventRow>();
        for (var position : ordered.descendingSet()) {
            if (position.sequence() > through) continue;
            Event saved = verifiedEvent(position.sequence());
            Map<String,Object> data = Model.JSON.readValue(saved.payload(), new com.fasterxml.jackson.core.type.TypeReference<>() {});
            data.put("previousHash", saved.previous());
            data.put("hash", saved.hash());
            rows.add(new AuditSearch.EventRow(position, data));
            if (rows.size() == limit) break;
        }
        return rows;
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
