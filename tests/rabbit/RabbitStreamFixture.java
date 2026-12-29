import io.github.rivomesh.rabbitstream.internal.client.Environment;
import io.github.rivomesh.rabbitstream.internal.client.OffsetSpecification;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

class RabbitStreamFixture {
    public static void main(String[] args) throws Exception {
        String stream = args[2];
        var builder = Environment.builder().host("127.0.0.1").port(Integer.parseInt(args[0]))
                .username(args[3]).password(System.getenv("RM_RABBIT_TEST_PASSWORD"));
        if (Boolean.parseBoolean(System.getenv("RM_RABBIT_TEST_TLS"))) builder.tls();
        try (var environment = builder.build()) {
            if ("prepare-super".equals(args[1])) {
                environment.streamCreator().stream(stream).superStream().partitions(3).creator().create();
                System.out.println("FIXTURE_READY");
                return;
            }
            if ("delete-super".equals(args[1])) {
                environment.deleteSuperStream(stream);
                return;
            }
            if ("delete".equals(args[1])) {
                environment.deleteStream(stream);
                return;
            }
            if ("prepare".equals(args[1])) {
                if (!environment.streamExists(stream)) environment.streamCreator().stream(stream).create();
                System.out.println("FIXTURE_READY");
                return;
            }
            if ("ready".equals(args[1])) {
                if (!environment.streamExists(stream)) throw new IllegalStateException("ORIGINAL_STREAM_MISSING");
                System.out.println("FIXTURE_READY");
                return;
            }
            long limit;
            try {
                limit = environment.queryStreamStats(stream).committedOffset();
            } catch (io.github.rivomesh.rabbitstream.internal.client.NoOffsetException empty) {
                // Older brokers report chunk IDs only. Read until idle and let the
                // caller require the expected row IDs and transaction receipts.
                try { environment.queryStreamStats(stream).firstOffset(); }
                catch (io.github.rivomesh.rabbitstream.internal.client.NoOffsetException absent) { return; }
                limit = -1;
            }
            long completed = limit;
            var records = new LinkedBlockingQueue<String>();
            try (var consumer = environment.consumerBuilder().stream(stream).offset(OffsetSpecification.first())
                    .messageHandler((context, message) -> {
                        records.add("FIXTURE_EVENT " + new String(message.getBodyAsBinary(), StandardCharsets.UTF_8));
                        if (completed >= 0 && context.offset() >= completed) records.add("FIXTURE_END");
                    }).build()) {
                boolean received = false;
                for (;;) {
                    var record = records.poll(received && completed < 0 ? 1 : 8, TimeUnit.SECONDS);
                    if (record == null && received && completed < 0) return;
                    if (record == null) throw new IllegalStateException("STREAM_READ_TIMEOUT");
                    if ("FIXTURE_END".equals(record)) return;
                    received = true;
                    System.out.println(record);
                }
            }
        }
    }
}
