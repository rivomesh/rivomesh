package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.JdbcReaderAdmission;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.HashSet;
import java.util.Set;

/** Separate controller JVM for the reader-admission crash acceptance. */
public final class PostgresRekeyAdmissionNative {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static Connection open(String url) throws java.sql.SQLException {
        return JdbcConnections.open("org.postgresql.Driver", url, "rekey_owner", "");
    }

    public static void main(String[] args) throws Exception {
        var admission = JdbcTargets.requireMaintenance("POSTGRESQL").readerAdmission();
        String mode = args[0], target = args[1];
        if (mode.equals("inspect")) {
            try (var connection = open(target)) {
                var identity = admission.inspect(connection);
                System.out.println(String.join("|", identity.systemId(), identity.database(), "" + identity.databaseOid(),
                        identity.owner(), "" + identity.ownerOid()));
            }
            return;
        }

        String[] binding = args[3].split("\\|", -1);
        var identity = new JdbcReaderAdmission.Identity(binding[0], binding[1], Long.parseLong(binding[2]),
                binding[3], Long.parseLong(binding[4]));
        var request = new JdbcReaderAdmission.Request(identity, args[4], "-".equals(args[5]) ? null : args[5], args[6]);
        var folder = Path.of(args[7]);
        var before = JSON.readTree(Files.readString(folder.resolve("before.json")));
        String observe = Files.readString(folder.resolve("observe.sql"));
        String swap = Files.readString(folder.resolve("swap.sql"));
        var result = admission.execute(request, () -> open(args[2]), () -> {
            if ("recover-window".equals(mode)) {
                System.out.println("OWNER_RECONNECT_WINDOW");
                try { Thread.sleep(4000); }
                catch (InterruptedException interrupted) { throw new java.sql.SQLException("RECONNECT_INTERRUPTED", interrupted); }
            }
            return open(target);
        }, (connection, recovering) -> {
            var observed = read(connection, observe);
            if ("refuse-proof".equals(mode)) throw new IllegalStateException("FIXTURE_UNCONFIRMED_NATIVE_RECEIPT");
            if ("pause-before".equals(mode)) pause("DRAINED");
            if ("pause-after".equals(mode)) {
                if (recovering || !before.equals(observed)) throw new IllegalStateException("FIXTURE_ORIGINAL_CHANGED");
                connection.setAutoCommit(false);
                try (var statement = connection.createStatement()) {
                    statement.execute(swap);
                    requireApplied(before, read(connection, observe));
                    connection.commit();
                }
                connection.setAutoCommit(true);
                pause("NATIVE_COMMITTED");
            }
            if (before.equals(observed)) return JdbcReaderAdmission.Decision.ORIGINAL;
            requireApplied(before, observed);
            return JdbcReaderAdmission.Decision.APPLIED;
        }, 15_000);
        System.out.println(result.decision() + ":" + result.replay());
    }

    private static JsonNode read(Connection connection, String sql) throws Exception {
        try (var query = connection.createStatement(); var rows = query.executeQuery(sql)) {
            if (!rows.next()) throw new IllegalStateException("FIXTURE_RECEIPT_MISSING");
            return JSON.readTree(rows.getString(1));
        }
    }

    private static void requireApplied(JsonNode before, JsonNode after) {
        var oldCut = before.path("cut");
        var newCut = after.path("cut");
        boolean identityKept = Set.of("generation", "snapshot", "source_position", "stream_seq", "epoch").stream()
                .allMatch(field -> oldCut.path(field).equals(newCut.path(field)));
        var oldOids = oids(before);
        var newOids = oids(after);
        if (!identityKept || !before.path("rows").equals(after.path("rows")) || oldOids.size() != 5 || newOids.size() != 5
                || !java.util.Collections.disjoint(oldOids, newOids)
                || !"HASH (customer_id)".equals(after.path("key").asText())
                || !"after".equals(newCut.path("fingerprint").asText())
                || !"switch-hash-key".equals(newCut.path("operation").asText())
                || !after.path("parent").asText().equals(newCut.path("physical_oid").asText())) {
            throw new IllegalStateException("FIXTURE_UNCONFIRMED_NATIVE_RECEIPT");
        }
        for (int i = 0; i < before.path("leaves").size(); i++) {
            if (!after.path("leaves").path(i).path(1).equals(before.path("leaves").path(i).path(1))
                    || !after.path("leaves").path(i).path(2).equals(before.path("leaves").path(i).path(2))
                    || !after.path("leaves").path(i).path(0).asText().equals(newCut.path("layout").path(i).asText())) {
                throw new IllegalStateException("FIXTURE_UNCONFIRMED_NATIVE_LAYOUT");
            }
        }
    }

    private static Set<String> oids(JsonNode observed) {
        var ids = new HashSet<String>();
        for (String field : Set.of("parent", "index", "primary")) ids.add(observed.path(field).asText());
        for (var leaf : observed.path("leaves")) ids.add(leaf.path(0).asText());
        return ids;
    }

    private static void pause(String step) throws InterruptedException {
        System.out.println(step);
        Thread.sleep(60_000);
        throw new IllegalStateException("FIXTURE_CONTROLLER_NOT_INTERRUPTED");
    }
}
