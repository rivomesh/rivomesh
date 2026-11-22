import com.fasterxml.jackson.databind.ObjectMapper;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.JetStreamOptions;

import java.time.Duration;

/** Read the fixture stream by sequence without creating a consumer or advancing a cursor. */
public final class JetStreamFixtureReader {
    public static void main(String[] args) throws Exception {
        String[] servers = args[0].split(",");
        try (var connection = Nats.connect(new Options.Builder().servers(servers)
                .ignoreDiscoveredServers().maxReconnects(0)
                .connectionTimeout(Duration.ofSeconds(3)).build())) {
            var management = connection.jetStreamManagement(JetStreamOptions.builder()
                    .requestTimeout(Duration.ofSeconds(3)).build());
            if ("ready".equals(args[2])) {
                management.getAccountStatistics();
                return;
            }
            var info = management.getStreamInfo(args[1]);
            if ("leader".equals(args[2])) {
                System.out.println(info.getClusterInfo().getLeader());
                return;
            }

            if ("last-sequence".equals(args[2])) {
                System.out.println(info.getStreamState().getLastSequence());
                return;
            }
            if ("delete-last".equals(args[2])) {
                long sequence = info.getStreamState().getLastSequence();
                if (sequence < 1 || !management.deleteMessage(args[1], sequence))
                    throw new AssertionError("Failed to delete the last confirmed fixture message");
                System.out.println(sequence);
                return;
            }

            if (!"read".equals(args[2])) throw new IllegalArgumentException("Unknown operation");
            var state = info.getStreamState();
            var json = new ObjectMapper();
            for (long seq = state.getFirstSequence(); seq <= state.getLastSequence() && seq > 0; seq++) {
                var message = management.getMessage(args[1], seq);
                System.out.println(json.createArrayNode().add(seq).add(json.readTree(message.getData())));
            }
        }
    }
}
