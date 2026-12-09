package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;

public final class SavedMessageConnections {
    private record Connection(String id, String product, String endpoint, String roles) {}
    private static final List<Connection> CASES = List.of(
            new Connection("kafka", "KAFKA", "kafka://kafka.example", """
                {"SOURCE":{"username":"fixture","credential":"private-kafka","kafka":{"securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-512","additionalBootstrapServers":["secondary.example:9093"],"tlsTrustCertsFilePath":"/tmp/ca.pem"}}}
                """),
            new Connection("pulsar", "PULSAR", "pulsar+ssl://pulsar.example:6651", """
                {"SOURCE":{"credential":"private-pulsar","pulsar":{"adminUrl":"https://admin.example:8443","cluster":"primary","listenerName":"edge"}}}
                """),
            new Connection("pulsar-sink", "PULSAR", "pulsar://pulsar.example:6650", """
                {"SINK":{"listenerName":null}}
                """),
            new Connection("rabbit-queue", "RABBITMQ", "amqps://rabbit.example:5671", """
                {"SOURCE":{"username":"fixture","credential":"private-rabbit","rabbitQueue":{"adminUrl":"https://admin.example:15671"}}}
                """),
            new Connection("rabbit-stream", "RABBITMQ_STREAM", "rabbitmq-stream://rabbit.example:5552/%2F", """
                {"SOURCE":{"username":"fixture","credential":"private-stream"}}
                """),
            new Connection("rocketmq", "ROCKETMQ", "rocketmq://rocket.example:9876", """
                {"SOURCE":{"rocketmq":{"cluster":"primary","broker":"broker-a","endpoints":["rocketmq://secondary.example:9876"]}}}
                """),
            new Connection("artemis", "ACTIVEMQ_ARTEMIS", "artemis://artemis.example:61616", """
                {"SOURCE":{"username":"fixture","credential":"private-artemis","artemis":{"brokerName":"primary"}}}
                """),
            new Connection("classic", "ACTIVEMQ_CLASSIC", "activemq://classic.example:61616", """
                {"SOURCE":{"username":"fixture","credential":"private-classic","classic":{"brokerName":"broker-a","adminUrl":"http://admin.example:8161/api/jolokia/"}}}
                """)
    );

    public static void main(String[] args) throws Exception {
        var output = new TreeMap<String, Object>();
        try (var registry = new ConnectionRegistry(Path.of(args[1]), null, null, () -> {})) {
            for (var fixture : CASES) {
                if ("write".equals(args[0])) {
                    ObjectNode request = Model.JSON.createObjectNode()
                            .put("id", fixture.id).put("name", fixture.id)
                            .put("product", fixture.product).put("endpoint", fixture.endpoint);
                    request.set("roles", Model.JSON.readTree(fixture.roles));
                    try {
                        registry.save(null, request);
                    } catch (IllegalArgumentException invalid) {
                        throw new IllegalArgumentException(fixture.id + ": " + invalid.getMessage(), invalid);
                    }
                }
                ObjectNode read = Model.JSON.valueToTree(registry.get(fixture.id));
                read.remove(List.of("createdAt", "updatedAt", "revision"));
                output.put(fixture.id, read);
            }
        }
        System.out.println(Model.JSON.writeValueAsString(output));
    }
}
