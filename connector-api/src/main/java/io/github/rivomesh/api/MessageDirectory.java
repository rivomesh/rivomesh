package io.github.rivomesh.api;

import java.util.List;
import java.util.Map;

/** Optional metadata-only browser. Providers must never join groups or create topics/subscriptions. */
public interface MessageDirectory {
    enum Problem { AUTHENTICATION, AUTHORIZATION, TIMEOUT, UNREACHABLE, TLS, ADMIN_ENDPOINT, SDK_UNAVAILABLE, UNAVAILABLE }
    final class Failure extends Exception {
        public final Problem problem;
        public Failure(Problem problem) { super(problem.name()); this.problem=problem; }
    }

    enum Kind { ROOT, TENANT, NAMESPACE, TOPIC, PARTITION, SUBSCRIPTION, STREAM, CONSUMER_GROUP, CONSUMER, QUEUE, EXCHANGES, EXCHANGE, BINDING, STREAM_LOOKUP, QUEUE_LOOKUP, NODES, NODE, CLIENTS, CLIENT, SUBSCRIPTIONS, ROUTES, ROUTE, METRICS }
    record Request(Kind kind, String name, int offset) {
        public Request {
            if (kind == null || name == null || name.length()>512 || name.chars().anyMatch(Character::isISOControl)
                    || (kind==Kind.ROOT) != name.isEmpty() || offset<0 || offset>100_000)
                throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        }
    }
    record Item(Kind kind, String name, boolean expandable, Map<String,String> fields) {
        public Item {
            fields=Map.copyOf(fields);
            if (name==null || name.length()>512 || name.isBlank() || fields.size()>32
                    || fields.values().stream().anyMatch(v -> v.length()>512))
                throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        }
    }
    record Page(List<Item> items, Integer next, String observedAt) {
        public static Page of(Request request, List<Item> items) {
            if (items.size()>100_000) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
            int first=Math.min(request.offset(),items.size()), end=Math.min(items.size(),first+50);
            return new Page(List.copyOf(items.subList(first,end)),end<items.size()?end:null,java.time.Instant.now().toString());
        }
    }
    /** Optional, explicitly granted lookup of an existing group's progress for one topic page. */
    interface GroupProgress extends MessageDirectory {
        Page progress(MessageSourceProvider.Settings settings, Request topic, String group) throws Exception;
    }

    /** Stream-level progress using the saved stream login without creating a consumer. */
    interface StreamProgress extends MessageDirectory {}

    /** A management-only directory may require a different endpoint from the message broker. */
    default boolean directoryEndpoint(String endpoint) { return true; }

    Page explore(MessageSourceProvider.Settings settings, Request request) throws Exception;
}
