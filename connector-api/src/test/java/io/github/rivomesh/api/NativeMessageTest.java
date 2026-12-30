package io.github.rivomesh.api;

import io.github.rivomesh.api.NativeMessage.*;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NativeMessageTest {
    @Test void canonicalSequencesRetainTheProductErrorOnMalformedInputAndOverflow() {
        var error = new IllegalArgumentException("broker");
        assertEquals(0, MessageSourceProvider.parseSequence("0", () -> error));
        assertEquals(Long.MAX_VALUE, MessageSourceProvider.parseSequence("9223372036854775807", () -> error));
        for (String value : new String[]{null, "", "00", "01", "-1", "+1", " 1", "1 ", "１", "9223372036854775808"})
            assertSame(error, assertThrows(IllegalArgumentException.class,
                    () -> MessageSourceProvider.parseSequence(value, () -> error)));
    }

    @Test void messageAndProjectedColumnsKeepDistinctSourceTypesOnTheWire() {
        for (boolean nullable : List.of(true, false)) {
            for (var type : TableSchema.Type.values()) {
                var expected = new TableSchema.Column();
                expected.name = "payload";
                expected.type = type;
                expected.nullable = nullable;
                assertEquals(Codec.encode(expected), Codec.encode(TableSchema.Column.projected("payload", type, nullable)));
                expected.sourceType = type.name();
                assertEquals(Codec.encode(expected), Codec.encode(TableSchema.Column.messageField("payload", type, nullable)));
            }
        }
    }

    private final Octets binary = Octets.of(new byte[]{-1, 0});
    private final Instant deadline = Instant.parse("2030-01-01T00:00:00.000000001Z");

    private NativeMessage original(Octets payload, String ack) {
        return new NativeMessage(1, "source", "partition-1:42", binary, payload,
                List.of(new Attribute("x", "binary", binary), new Attribute("x", "text", null)),
                List.of(new Attribute("x", "opaque", binary)), "schema/2",
                deadline.minusSeconds(1).toString(), deadline.toString(),
                new Delivery(Contract.NATIVE, "partition-1", "batch", ack, "at-least-once", 5000L));
    }

    @Test void wireRoundTripPreservesDuplicateHeadersAndTombstones() {
        for (var input : List.of(original(binary, "journal"), original(Octets.of(new byte[0]), "journal"),
                original(null, "journal"))) {
            var restored = Codec.decode(Codec.encode(input), NativeMessage.class);
            assertEquals(input, restored);
            assertEquals(input.payload() == null, restored.tombstone());
            restored.key().bytes()[0] = 0;
            assertArrayEquals(new byte[]{-1, 0}, restored.key().bytes());
            assertFalse(restored.expiredAt(deadline.minusNanos(1)));
            assertTrue(restored.expiredAt(deadline));
        }
    }

    @Test void receiptIsBoundToSourceAndCursorAndDoesNotRewriteOriginal() {
        var input = original(binary, "journal");
        assertNotEquals(input.delivery(), original(binary, "target-commit").delivery());
        var receipt = new Receipt("source", "partition-1:42", "destination-8", "confirmed");
        assertTrue(Codec.decode(Codec.encode(receipt), Receipt.class).matches(input));
        assertFalse(new Receipt("source", "partition-1:43", "destination-8", "confirmed").matches(input));
        assertFalse(new Receipt("other", "partition-1:42", "destination-8", "confirmed").matches(input));
    }
}
