import io.github.rivomesh.transport.ibmmq.IbmMqTransport;
import java.util.Base64;
import java.util.List;

/** Uses the native client to seed and inspect the disposable end-to-end test queues. */
public final class NativeQueue {
    public static void main(String[] args) throws Exception {
        boolean read = "read".equals(args[0]);
        try (var queue = new IbmMqTransport(System.getenv("RM_IBM_ENDPOINT"), System.getenv("RM_IBM_USER"),
                System.getenv("RM_IBM_PASSWORD"),
                args[1], read, 1024 * 1024)) {
            if (!read) {
                queue.publish(List.of(Base64.getDecoder().decode(args[2])));
                return;
            }
            for (var delivery = queue.receive(); delivery != null; delivery = queue.receive()) {
                System.out.println(Base64.getEncoder().encodeToString(delivery.value()));
                queue.acknowledge();
            }
        }
    }
}
