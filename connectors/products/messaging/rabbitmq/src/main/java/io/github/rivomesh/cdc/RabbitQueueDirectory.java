package io.github.rivomesh.cdc;

import com.rabbitmq.client.ConnectionFactory;
import io.github.rivomesh.api.MessageDirectory.*;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/** Management only. The virtual host always comes from the saved AMQP URL. */
final class RabbitQueueDirectory {
    private static final int SIZE = 50;
    private static final Set<String> METRICS = Set.of("messages", "messages_ready",
            "messages_unacknowledged", "consumers", "message_bytes");

    static Page read(RabbitMqQueueCdcSource.Settings saved, Request request) throws Exception {
        if (request.offset() % SIZE != 0)
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var factory = new ConnectionFactory();
        factory.setUri(saved.url());
        String host = factory.getVirtualHost();
        if (host.equals(".") || host.equals("..") || host.isEmpty()) throw new Failure(Problem.ADMIN_ENDPOINT);
        String path = URLEncoder.encode(host, StandardCharsets.UTF_8).replace("+", "%20");
        int page = 1 + request.offset() / SIZE;
        boolean exchange = request.kind() == Kind.EXCHANGES;
        if (exchange && !request.name().equals(host)) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        boolean bindings = request.kind() == Kind.EXCHANGE || request.kind() == Kind.QUEUE;
        String resource = switch (request.kind()) {
            case ROOT -> "queues/" + path;
            case EXCHANGES -> "exchanges/" + path;
            case EXCHANGE -> "exchanges/" + path + "/" + segment(request.name()) + "/bindings/source";
            case QUEUE -> "queues/" + path + "/" + segment(request.name()) + "/bindings";
            default -> throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        };
        var url = URI.create(saved.adminUrl()).resolve("/api/" + resource + (bindings ? "" :
                "?pagination=true&page_size=" + (exchange ? SIZE : SIZE-1) + "&page=" + page
                + "&columns=name,vhost,type,durable,messages,messages_ready,messages_unacknowledged,consumers,message_bytes,auto_delete,internal,message_stats"));
        var builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3));
        if (saved.ca() != null) builder.sslContext(io.github.rivomesh.api.BrokerCa.context(saved.ca()));
        String auth = Base64.getEncoder().encodeToString((saved.username() + ":" + saved.password())
                .getBytes(StandardCharsets.UTF_8));
        var http = HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(5))
                .header("Authorization", "Basic " + auth).GET().build();
        try (var client = builder.build()) {
            var response = client.send(http, ignored -> RabbitReceiptStream.managementBody());
            switch (response.statusCode()) {
                case 401 -> throw new Failure(Problem.AUTHENTICATION);
                case 403 -> throw new Failure(Problem.AUTHORIZATION);
                case 404 -> throw new Failure(Problem.ADMIN_ENDPOINT);
                case 200 -> { }
                default -> throw new Failure(Problem.UNAVAILABLE);
            }
            var data = Codec.JSON.readTree(response.body());
            if (bindings) return bindings(request, host, data);
            var rows = data.path("items");
            if (!rows.isArray() || rows.size() > (exchange ? SIZE : SIZE-1) || data.path("page").asInt() != page
                    || !data.path("page_count").isIntegralNumber()) throw new Failure(Problem.UNAVAILABLE);
            var items = new ArrayList<Item>();
            if (page == 1 && !exchange)
                items.add(new Item(Kind.EXCHANGES, host, true, Map.of()));
            for (var row : rows) {
                if (!host.equals(row.path("vhost").textValue()) || !row.path("name").isTextual())
                    throw new Failure(Problem.UNAVAILABLE);
                var fields = new LinkedHashMap<String,String>();
                fields.put("vhost", host);
                if (row.path("type").isTextual()) fields.put("type", row.get("type").textValue());
                if (row.path("durable").isBoolean()) fields.put("durable", row.get("durable").asText());
                for (var key : METRICS)
                    if (row.path(key).isIntegralNumber()) fields.put(key, row.get(key).asText());
                for (var key : List.of("auto_delete", "internal"))
                    if (row.path(key).isBoolean()) fields.put(key, row.get(key).asText());
                if (exchange) {
                    for (var key : List.of("publish_in","publish_out")) {
                        var count = row.path("message_stats").path(key);
                        fields.put(key, count.isIntegralNumber() ? count.asText() : "MISSING");
                    }
                }
                String name = row.get("name").textValue();
                if (exchange && name.isEmpty()) name = "amq.default";
                items.add(new Item(exchange ? Kind.EXCHANGE : Kind.QUEUE, name, true, fields));
            }
            Integer next = page < data.get("page_count").asInt() && request.offset() < 100000
                    ? request.offset() + SIZE : null;
            return new Page(List.copyOf(items), next, Instant.now().toString());
        }
    }

    private static String segment(String name) {
        if (name.equals(".") || name.equals("..") || name.isBlank()
                || name.getBytes(StandardCharsets.UTF_8).length > 255)
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        return URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static Page bindings(Request request, String host, com.fasterxml.jackson.databind.JsonNode rows)
            throws Failure {
        if (!rows.isArray() || rows.size() > 100000) throw new Failure(Problem.UNAVAILABLE);
        var items = new ArrayList<Item>();
        for (var row : rows) {
            String source = row.path("source").textValue();
            String dest = row.path("destination").textValue();
            String type = row.path("destination_type").textValue();
            String key = row.path("routing_key").textValue();
            if (!host.equals(row.path("vhost").textValue()) || source == null || dest == null
                    || type == null || !Set.of("queue","exchange").contains(type) || key == null)
                throw new Failure(Problem.UNAVAILABLE);
            if (source.isEmpty()) source = "amq.default";
            if (request.kind() == Kind.QUEUE ? !type.equals("queue") || !dest.equals(request.name())
                    : !source.equals(request.name())) throw new Failure(Problem.UNAVAILABLE);
            items.add(new Item(Kind.BINDING, request.kind() == Kind.QUEUE ? source : dest, false,
                    Map.of("exchangeName",source,"destinationName",dest,"destinationType",type,"routingKey",key)));
        }
        return Page.of(request, items);
    }
}
