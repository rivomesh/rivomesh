package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlQueryEvidence;
import io.github.rivomesh.api.SourcePosition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MysqlQueryJournalTest {
    private static final String SERVER = "9ef47a72-178d-40a5-9173-82a9bcc8142b";
    @TempDir Path directory;

    @Test void retainsOnlyTheObservationBoundToTheFailedGenerationAndIntactCheckpoint() throws Exception {
        var fixture = new JournalTest();
        fixture.directory = directory;
        JdbcJournal.Settings settings = fixture.settings();
        settings.sourceEvidenceProduct = "MYSQL";
        SourcePosition checkpoint = cut(10);
        MysqlQueryEvidence event = new MysqlQueryEvidence(Codec.sha256(Codec.encode(checkpoint)),
                SERVER + ":11", SERVER, "binlog.000001", 200, 300, "sales", Codec.sha256("synthetic DDL"), 13);
        var constructor = Class.forName(MysqlQueryEvidence.class.getName() + "$Blocked")
                .getDeclaredConstructor(MysqlQueryEvidence.class);
        constructor.setAccessible(true);
        Throwable failure = (Throwable) constructor.newInstance(event);
        try (var journal = new JdbcJournal(settings)) {
            fixture.initialize(journal);
            var lease = journal.claim("owner", 30000);
            journal.baseline(lease, checkpoint);
            journal.failPipeline(lease, MysqlQueryEvidence.FAILURE_CODE, PipelineFailure.Phase.DDL,
                    failure);
            assertThrows(JdbcJournal.Fenced.class, () -> journal.failPipeline(lease,
                    MysqlQueryEvidence.FAILURE_CODE, PipelineFailure.Phase.DDL, failure));
        }

        try (var journal = new JdbcJournal(settings)) {
            assertEquals(checkpoint, journal.captured());
            assertEquals(event, review(journal, 1, checkpoint).get("event"));
            assertEquals("MYSQL_QUERY_EVIDENCE_INVALID", review(journal, 1, cut(11)).get("code"));
            assertEquals("MYSQL_QUERY_EVIDENCE_UNRECORDED", review(journal, 2, checkpoint).get("code"));
            try (var connection = journal.connect()) {
                JdbcJournal.execute(connection, "UPDATE " + journal.table("mysql_query_failure")
                        + " SET payload_hash=?", "0".repeat(64));
            }
            assertEquals("MYSQL_QUERY_EVIDENCE_INVALID", review(journal, 1, checkpoint).get("code"));
            assertEquals(checkpoint, journal.captured());
            assertEquals(MysqlQueryEvidence.FAILURE_CODE, journal.status().get("errorCode"));
        }
    }

    private static Map<?, ?> review(JdbcJournal journal, long generation, SourcePosition checkpoint) throws Exception {
        return (Map<?, ?>) journal.sourceFailureEvidence(MysqlQueryEvidence.FAILURE_CODE, generation, checkpoint)
                .get("blockedMysqlQueryEvent");
    }

    private static SourcePosition cut(int sequence) {
        return new SourcePosition(1, "MYSQL", "test", Map.of(
                "gtidSet", SERVER + ":1-" + sequence, "serverUuid", SERVER, "file", "binlog.000001", "offset", "150"));
    }
}
