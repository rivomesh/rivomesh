package io.github.rivomesh.cdc;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class FidelityCrashTest {
    @TempDir Path directory;

    @Test void reopenAfterAppendAndAfterCommitBeforeAcknowledgement() throws Exception {
        var fixture = new FanoutDispatcherTest();
        fixture.directory = directory;
        var settings = fixture.target("fast");
        var table = JdbcSinkTest.schema(false);
        table.columns.get(2).type = TableSchema.Type.BYTES;
        var first = JdbcSinkTest.insert(table, 1, null);
        first.after.set(2, Cell.value("/wAA"));
        var second = JdbcSinkTest.insert(table, 2, "after");
        second.after.set(2, Cell.value(""));
        var original = JdbcSinkTest.transaction(1, first, second);
        var bytes = Codec.encode(original);
        var subscriptions = List.of("fast");
        try (var journal = new JdbcJournal(fixture.journal()); var sink = new JdbcSink(settings)) {
            journal.initialize(settings.fingerprint, "generation", subscriptions);
            var lease = journal.claim("first", 30000);
            sink.activate(lease.epoch);
            JdbcSinkTest.emptySnapshot(sink, lease.epoch, table);
            journal.append(lease, original);
            journal.release(lease);
        }
        try (var journal = new JdbcJournal(fixture.journal()); var sink = new JdbcSink(settings)) {
            assertThrows(IllegalStateException.class, () -> journal.verifyIdentity(Codec.sha256("changed"), subscriptions));
            journal.verifyIdentity(settings.fingerprint, subscriptions);
            var lease = journal.claim("second", 30000);
            var record = journal.read("fast", 1).getFirst();
            assertEquals(bytes, Codec.encode(record.transaction));
            sink.activate(lease.epoch);
            sink.prepare(lease.epoch, table);
            sink.apply(lease.epoch, record.sequence, record.transaction);
            assertEquals(0, journal.subscriptions().getFirst().acknowledged);
            journal.release(lease);
        }
        for (int i=0;i<2;i++) {
            try (var journal = new JdbcJournal(fixture.journal()); var sink = new JdbcSink(settings)) {
                journal.verifyIdentity(settings.fingerprint, subscriptions);
                var lease = journal.claim("replay", 30000);
                sink.activate(lease.epoch);
                sink.prepare(lease.epoch, table);
                new FanoutDispatcher(journal, lease, List.of(sink), Map.of(table.id,table), r -> r.transaction).drain(10);
                assertEquals(1, journal.subscriptions().getFirst().acknowledged);
                assertEquals(1, sink.checkpoint().sequence);
                assertEquals(2, JdbcSinkTest.count(settings, "items"));
                journal.release(lease);
            }
        }
    }
}
