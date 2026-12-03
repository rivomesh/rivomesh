package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static io.github.rivomesh.GaussDbSqlDecoding.Frame;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

final class GaussDbSqlDecodingTest {
    private static final String INSERT = """
            {"table_name":"sales.orders","op_type":"INSERT","columns_name":["id","note","tag"],
             "columns_type":["bigint","text","text"],"columns_val":["9223372036854775807",null,"null"],
             "old_keys_name":[],"old_keys_type":[],"old_keys_val":[]}
            """;

    @Test void documentedLsnEnvelopeCommitsBeforeAdvanceAndKeepsPartialTransactionPending() throws Exception {
        var frames = new ArrayList<>(transaction("21", "0/30"));
        frames.add(new Frame("0/30", "22", "BEGIN 22"));
        frames.add(new Frame("0/32", "22", INSERT));
        var actions = new ArrayList<String>();
        long position = GaussDbSqlDecoding.apply(frames, 0x10, 0x10, 10, transaction -> {
            var change = transaction.changes().getFirst();
            assertEquals("sales.orders", change.relation());
            assertEquals("INSERT", change.operation());
            assertEquals(List.of(new GaussDbSqlDecoding.Column("id", "bigint", "9223372036854775807"),
                    new GaussDbSqlDecoding.Column("note", "text", null),
                    new GaussDbSqlDecoding.Column("tag", "text", "null")), change.columns());
            actions.add("journal-" + transaction.commitLsn());
        }, acknowledged -> {
            actions.add("slot-" + acknowledged);
            return acknowledged;
        });
        assertEquals(0x30, position);
        assertEquals(List.of("journal-48", "slot-48"), actions);
    }

    @Test void centralizedBReadsTheObservedSqlEnvelopeAndJsonLiterals() throws Exception {
        String row = """
                {"table_name":"sales.orders","op_type":"INSERT",
                "columns_name":["id","note","tag","body","optional","created_at"],
                "columns_type":["bigint","character varying","text","json","json","timestamp without time zone"],
                "columns_val":["31","'O''Reilly'","'null'","'null'","null","'2026-12-02 08:00:00'"],
                "old_keys_name":[],"old_keys_type":[],"old_keys_val":[]}
                """;
        var frames = List.of(new Frame("0/12", "21", "BEGIN 21 "),
                new Frame("0/12", "21", row),
                new Frame("0/30", "21", "COMMIT 21 CSN 108"));
        long start = PostgresSourcePosition.parse("0/10");
        long commit = PostgresSourcePosition.parse("0/30");
        var actions = new ArrayList<String>();
        assertEquals(commit, GaussDbSqlDecoding.apply(frames, start, start, 10, true, transaction -> {
            assertEquals(List.of("31", "O'Reilly", "null", "null", "2026-12-02 08:00:00"),
                    transaction.changes().getFirst().columns().stream().map(GaussDbSqlDecoding.Column::value)
                            .filter(java.util.Objects::nonNull).toList());
            org.junit.jupiter.api.Assertions.assertNull(transaction.changes().getFirst().columns().get(4).value());
            actions.add("journal");
        }, value -> {
            assertEquals(commit, value);
            actions.add("slot");
            return value;
        }));
        assertEquals(List.of("journal", "slot"), actions);

        var invalid = List.of(frames.getFirst(), new Frame(frames.get(1).location(), "22", row), frames.getLast());
        assertCode("GAUSSDB_CDC_TRANSACTION_INVALID", invalid, start, start);
    }

    @Test void aCrashAfterTheDurableWriteReplaysWithoutWritingTheSameTransactionAgain() throws Exception {
        var frames = transaction("21", "0/30");
        var committed = new ArrayList<Long>();
        assertThrows(IOException.class, () -> GaussDbSqlDecoding.apply(frames, 0x10, 0x10, 10,
                tx -> committed.add(tx.commitLsn()), ignored -> { throw new IOException("lost connection"); }));
        long position = GaussDbSqlDecoding.apply(frames, 0x10, 0x30, 10,
                ignored -> fail("already durable"), acknowledged -> acknowledged);
        assertEquals(0x30, position);
        assertEquals(List.of(0x30L), committed);
    }

    @Test void failedWritesAndInconsistentPositionsNeverAdvanceTheSlot() {
        var frames = transaction("21", "0/30");
        var failure = assertThrows(IOException.class, () -> GaussDbSqlDecoding.apply(frames, 0x10, 0x10, 10,
                ignored -> { throw new IOException("journal unavailable"); },
                ignored -> fail("attempted to advance before a durable write")));
        assertEquals("journal unavailable", failure.getMessage());
        assertCode("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL", frames, 0x20, 0x10);
        assertCode("GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING", frames, 0x10, 0x20);
    }

    @Test void rejectsCsnEnvelopesUnknownOperationsAndMalformedTuplesBeforeAcknowledging() {
        assertCode("GAUSSDB_CDC_TRANSACTION_INVALID",
                List.of(new Frame("0/0", "21", "BEGIN CSN: 102")), 0x10, 0x10);
        assertCode("GAUSSDB_CDC_OPERATION_UNSUPPORTED", List.of(
                new Frame("0/12", "21", "BEGIN 21"),
                new Frame("0/14", "21", INSERT.replace("INSERT", "TRUNCATE"))), 0x10, 0x10);
        assertCode("GAUSSDB_CDC_TUPLE_INVALID", List.of(
                new Frame("0/12", "21", "BEGIN 21"),
                new Frame("0/14", "21", INSERT.replace("\"9223372036854775807\",null,\"null\"", "1"))), 0x10, 0x10);
    }

    @Test void requiresVerifiedSlotAdvanceBeforePersistingAnotherCommit() {
        var frames = new ArrayList<>(transaction("21", "0/30"));
        frames.addAll(transaction("22", "0/40"));
        var committed = new ArrayList<Long>();
        var failure = assertThrows(IOException.class, () -> GaussDbSqlDecoding.apply(frames, 0x10, 0x10, 10,
                tx -> committed.add(tx.commitLsn()), ignored -> 0x10));
        assertEquals("GAUSSDB_CDC_SLOT_ADVANCE_UNVERIFIED", failure.getMessage());
        assertEquals(List.of(0x30L), committed);
    }

    private static List<Frame> transaction(String xid, String end) {
        return List.of(new Frame("0/12", xid, "BEGIN " + xid), new Frame("0/14", xid, INSERT),
                new Frame(end, xid, "COMMIT " + xid + " (at 2026-01-01 00:00:00+08) CSN 108"));
    }

    private static void assertCode(String code, List<Frame> frames, long confirmed, long durable) {
        var failure = assertThrows(IOException.class, () -> GaussDbSqlDecoding.apply(frames, confirmed, durable, 10,
                ignored -> fail("unexpected journal write"), ignored -> fail("unexpected slot advance")));
        assertEquals(code, failure.getMessage());
    }
}
