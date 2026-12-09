package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.Set;

final class MessageConnectionFixtures {
    private MessageConnectionFixtures() {}

    static Map<String, String> endpoints() {
        return Map.ofEntries(Map.entry("KAFKA", "kafka://broker.example:9092"),
                Map.entry("RABBITMQ", "amqps://broker.example:5671"), Map.entry("PULSAR", "pulsar+ssl://broker.example:6651"),
                Map.entry("RABBITMQ_QUEUE", "amqps://broker.example:5671/%2F"),
                Map.entry("RABBITMQ_STREAM", "rabbitmq-stream://broker.example:5552/%2F"),
                Map.entry("ROCKETMQ", "rocketmq://broker.example:9876"), Map.entry("ACTIVEMQ_CLASSIC", "activemq://broker.example:61616"),
                Map.entry("ACTIVEMQ_ARTEMIS", "artemis://broker.example:61616"), Map.entry("EMQX", "mqtts://broker.example:8883"),
                Map.entry("IBM_MQ", "ibmmqs://broker.example:1414/QM1/APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dmq.example"));
    }

    static Set<String> verifiedProducts() {
        return Set.of("ACTIVEMQ_ARTEMIS", "ACTIVEMQ_CLASSIC", "EMQX", "IBM_MQ", "KAFKA", "PULSAR",
                "RABBITMQ", "RABBITMQ_STREAM", "ROCKETMQ");
    }

    static void customize(ObjectNode request, JsonNode product) {
        String id = product.path("id").asText();
        if (!endpoints().containsKey(id)) return;
        if ("ROCKETMQ".equals(id)) request.remove("credential");
        if (java.util.Set.of("RABBITMQ_STREAM", "EMQX", "IBM_MQ").contains(id)) request.put("username", "fixture");
        var roles = request.withObjectProperty("roles");
        for (var capability : product.path("roles")) {
            String role = capability.path("role").asText();
            var options = roles.withObjectProperty(role);
            if ("ROCKETMQ".equals(id) && "SOURCE".equals(role)) options.remove("credential");
            if ("SOURCE".equals(role)) switch (id) {
                case "KAFKA" -> {
                    options.put("username", "fixture");
                    options.putObject("kafka").put("securityProtocol", "SASL_SSL");
                }
                case "PULSAR" -> options.putObject("pulsar").put("adminUrl", "https://broker.example:8443")
                        .put("cluster", "fixture").put("listenerName", "custom:pulsar-fixture/vpc-fixture/subnet-fixture");
                case "RABBITMQ", "RABBITMQ_QUEUE" -> {
                    options.put("username", "fixture");
                    options.putObject("rabbitQueue").put("adminUrl", "https://broker.example:15671");
                }
                case "RABBITMQ_STREAM" -> options.put("username", "fixture");
                case "ROCKETMQ" -> options.putObject("rocketmq").put("broker", "fixture").put("cluster", "fixture");
                case "ACTIVEMQ_CLASSIC" -> {
                    options.put("username", "fixture");
                    options.putObject("classic").put("brokerName", "fixture")
                            .put("adminUrl", "http://broker.example:8161/api/jolokia");
                }
                case "ACTIVEMQ_ARTEMIS" -> {
                    options.put("username", "fixture");
                    options.putObject("artemis").put("brokerName", "fixture");
                }
            }
        }
    }
}
