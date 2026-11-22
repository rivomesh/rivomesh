import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageEvent;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Reads a settled persistent topic from its original ledger entries to the observed last message. */
public final class PulsarFixtureReader {
    public static void main(String[] args) throws Exception {
        if (args.length != 3 && args.length != 4)
            throw new IllegalArgumentException("Expected service URL, admin URL, topic and optional fixture action");
        String topic = args[2];
        if (args.length == 4) {
            if (!"persistent://public/default/rivomesh-postgres-parity".equals(topic)
                    || !"http://pulsar:8080".equals(args[1]))
                throw new IllegalArgumentException("Fixture actions require the disposable PostgreSQL profile topic");
            try (var admin = PulsarAdmin.builder().serviceHttpUrl(args[1]).build()) {
                switch (args[3]) {
                    case "delete" -> admin.topics().delete(topic, true);
                    case "exists" -> System.out.println(admin.topics().getList("public/default").contains(topic));
                    default -> throw new IllegalArgumentException("Unknown fixture action");
                }
            }
            return;
        }
        try (var admin = PulsarAdmin.builder().serviceHttpUrl(args[1]).build();
             var client = PulsarClient.builder().serviceUrl(args[0]).operationTimeout(5, TimeUnit.SECONDS).build()) {
            MessageId last;
            try {
                last = admin.topics().getLastMessageId(topic);
            } catch (PulsarAdminException.NotFoundException provisioning) {
                return;
            }
            if (!(last instanceof MessageIdAdv terminal) || terminal.getPartitionIndex() != -1
                    || terminal.getBatchIndex() != -1)
                throw new IllegalStateException("Expected an unpartitioned topic cut: " + last);
            if (terminal.getEntryId() < 0) return;
            try (var reader = client.newReader(Schema.BYTES).topic(topic).startMessageId(MessageId.earliest).create()) {
                for (int index = 0; index < 128; index++) {
                    var message = reader.readNext(5, TimeUnit.SECONDS);
                    if (message == null)
                        throw new IllegalStateException("Pulsar reader did not reach retained cut " + last);
                    if (!(message.getMessageId() instanceof MessageIdAdv id)
                            || id.getLedgerId() < 0 || id.getEntryId() < 0
                            || id.getPartitionIndex() != -1 || id.getBatchIndex() != -1)
                        throw new IllegalStateException("Expected an unbatched native ledger entry");
                    byte[] body = message.getData();
                    String json = new String(body, StandardCharsets.UTF_8);
                    var event = Codec.decode(json, MessageEvent.class);
                    String channel = message.getProperty("rivomesh_channel");
                    if (event.version != 1 || event.id == null || !event.id.equals(message.getProperty("rivomesh_event_id"))
                            || event.namespace == null || channel == null || !channel.startsWith(event.namespace + "."))
                        throw new IllegalStateException("Pulsar entry and envelope differ");
                    String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
                    System.out.println(Codec.encode(List.of(List.of(id.getLedgerId(), id.getEntryId(), hash),
                            Codec.JSON.readTree(json))));
                    if (id.getLedgerId() == terminal.getLedgerId() && id.getEntryId() == terminal.getEntryId()) return;
                }
                throw new IllegalStateException("Topic exceeded the fixture limit");
            }
        }
    }
}
