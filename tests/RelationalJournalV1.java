import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.SourceTransaction;

import java.util.List;
import java.util.Map;

/** Runs seed, resume and verify with successive JARs against the same disposable JDBC journal. */
public final class RelationalJournalV1 {
    private static final String FINGERPRINT = Codec.sha256("native-journal-v1-fixture");
    private static final String GENERATION = "native-fixture-generation";
    private static final List<String> SUBSCRIBERS = List.of("target");

    public static void main(String[] args) throws Exception {
        var settings = new JdbcJournal.Settings();
        settings.setLegacyProductId(args[1]);
        settings.driver = args[2];
        settings.url = args[3];
        settings.namespace = args[4];
        settings.pipelineId = args[5];
        settings.username = System.getenv("RIVOMESH_JOURNAL_TEST_USER");
        settings.password = System.getenv("RIVOMESH_JOURNAL_TEST_PASSWORD");
        if (settings.username == null || settings.password == null)
            throw new IllegalArgumentException("A disposable journal database login is required");
        try (var journal = new JdbcJournal(settings)) {
            switch (args[0]) {
                case "seed" -> seed(journal);
                case "resume" -> resume(journal);
                case "verify" -> verify(journal, 2);
                default -> throw new IllegalArgumentException("Expected seed, resume, or verify");
            }
        }
        System.out.println("NATIVE_JOURNAL_V1_" + args[0].toUpperCase(java.util.Locale.ROOT) + "_ACCEPTED");
    }

    private static void seed(JdbcJournal journal) throws Exception {
        journal.initialize(FINGERPRINT, GENERATION, SUBSCRIBERS);
        var lease = journal.claim("legacy-worker", 30000);
        require(lease.epoch == 1, "Expected a fresh fixture journal");
        journal.baseline(lease, position(0));
        append(journal, lease, 1);
        journal.release(lease);
        verify(journal, 1);
    }

    private static void resume(JdbcJournal journal) throws Exception {
        verify(journal, 1);
        var lease = journal.claim("new-worker", 30000);
        require(lease.epoch == 2, "Worker epoch did not advance");
        try {
            journal.append(new Journal.Lease("legacy-worker", 1), transaction(2));
            throw new AssertionError("Old worker could still append");
        } catch (JdbcJournal.Fenced expected) {
            // The persisted journal fences the previous worker.
        }
        require(journal.append(lease, transaction(1)) == 1, "Old transaction was written again");
        append(journal, lease, 2);
        journal.release(lease);
        verify(journal, 2);
    }

    private static void append(JdbcJournal journal, Journal.Lease lease, long sequence) throws Exception {
        require(journal.append(lease, transaction(sequence)) == sequence, "Append sequence changed");
        journal.acknowledge(lease, SUBSCRIBERS.getFirst(), sequence);
    }

    private static void verify(JdbcJournal journal, long sequence) throws Exception {
        journal.verifyIdentity(FINGERPRINT, SUBSCRIBERS);
        require(GENERATION.equals(journal.status().get("generation")), "Journal generation changed");
        require(journal.subscriptions().getFirst().acknowledged == sequence, "Acknowledgement changed");
        require(position(sequence).equals(journal.captured()), "Source position changed");
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static SourcePosition position(long sequence) {
        return new SourcePosition(1, "MYSQL", "journal-fixture", Map.of("sequence", Long.toString(sequence)));
    }

    private static SourceTransaction transaction(long sequence) {
        var transaction = new SourceTransaction();
        transaction.id = "fixture-transaction-" + sequence;
        transaction.streamGeneration = GENERATION;
        transaction.position = position(sequence);
        return transaction;
    }
}
