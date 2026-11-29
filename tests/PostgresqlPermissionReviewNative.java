package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;

import java.nio.file.Path;
import java.util.Properties;

/** Holds a fixture slot without acknowledging changes, or runs the normal mapping preview. */
public final class PostgresqlPermissionReviewNative {
    public static void main(String[] args) throws Exception {
        if (args.length == 1) {
            var pipeline = PipelineConfig.load(Path.of(args[0]));
            System.out.println(Codec.encode(PipelineEngine.previewProjection(pipeline)));
            return;
        }
        var settings = new Properties();
        settings.setProperty("user", "permit_reader");
        settings.setProperty("password", System.getenv("RIVO_PG_PERMISSION_PASSWORD"));
        settings.setProperty("replication", "database");
        settings.setProperty("assumeMinServerVersion", "17");
        settings.setProperty("preferQueryMode", "simple");
        try (var database = new org.postgresql.Driver().connect(args[0], settings);
             var stream = database.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical()
                     .withSlotName("explicit_history").withStartPosition(LogSequenceNumber.valueOf(args[1]))
                     .withSlotOption("proto_version", 1).withSlotOption("publication_names", "permit_publication").start()) {
            System.in.read();
        }
    }
}
