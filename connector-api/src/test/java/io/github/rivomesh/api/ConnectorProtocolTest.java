package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageEvent;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceTransaction;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConnectorProtocolTest {
    private static final String ORIGINAL_CAPTURE = """
            {"id":"source-commit","streamGeneration":"generation","position":{"formatVersion":1,"sourceType":"POSTGRESQL","sourceId":"warehouse","payload":{"lsn":"0/16"}},"kind":"DATA","changes":[],"attributes":{}}
            """.strip();

    @Test void readsAndReemitsOriginalCaptureBytes() {
        var transaction = Codec.decode(ORIGINAL_CAPTURE, SourceTransaction.class);
        transaction.validate();
        transaction.sourceCommittedAt = Instant.EPOCH;
        assertEquals(ORIGINAL_CAPTURE, Codec.encode(transaction));
        assertEquals(Codec.sha256(ORIGINAL_CAPTURE), Codec.sha256(Codec.encode(transaction)));
        assertEquals("warehouse", transaction.position.getSourceId());
        assertEquals("0/16", transaction.position.getPayload().get("lsn"));
        assertNotEquals(Cell.missing(), Cell.value(null));
    }

    @Test void rejectsUnknownExplicitPositionAndEventVersions() {
        var transaction = Codec.decode(ORIGINAL_CAPTURE.replace("\"formatVersion\":1", "\"formatVersion\":2"),
                SourceTransaction.class);
        assertEquals("SOURCE_POSITION_VERSION_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                transaction::validate).getMessage());
        var event = Codec.decode("{\"version\":2}", MessageEvent.class);
        assertFalse(event.supportedFormat());
        assertEquals("MESSAGE_EVENT_VERSION_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                event::requireSupportedFormat).getMessage());
        assertTrue(new MessageEvent().supportedFormat());
        var retainedPosition = new SourcePosition(1, "POSTGRESQL", "warehouse", Map.of("lsn", "0/16"));
        assertEquals(retainedPosition, Codec.decode(Codec.encode(retainedPosition), SourcePosition.class));
    }

    @Test void reconcilesOnlyTheExactProjectedCommitWithoutChangingCheckpointBytes() {
        var checkpoint = new SinkAdapter.Checkpoint();
        checkpoint.epoch = 2;
        checkpoint.sequence = 9;
        checkpoint.transactionId = "source-commit";
        checkpoint.transactionHash = Codec.sha256(ORIGINAL_CAPTURE);
        var persisted = Codec.JSON.valueToTree(checkpoint);
        assertEquals(4, persisted.size());
        assertFalse(persisted.has("version"));

        var transaction = Codec.decode(ORIGINAL_CAPTURE, SourceTransaction.class);
        checkpoint.requireTransaction(9, transaction);
        assertThrows(IllegalStateException.class, () -> checkpoint.requireTransaction(10, transaction));
        transaction.streamGeneration = "other-journal-generation";
        assertEquals("COMMITTED_SINK_CONTENT_MISMATCH", assertThrows(IllegalStateException.class,
                () -> checkpoint.requireTransaction(9, transaction)).getMessage());
    }

    @Test void conversionIdentityChangesWithTheScopeOrColumnPolicy() {
        var source = new ConversionPlan.SourceSchema("orders", 3, "schema-digest");
        var destination = new ConversionPlan.Destination("pg", "POSTGRESQL", "warehouse", "orders");
        var column = new ConversionPlan.Column("amount", "amount", "DECIMAL(20,0)", true, null);
        var plan = new ConversionPlan(1, source, destination, "DOWNGRADE_BUSINESS", null, List.of(column));
        assertEquals(plan, Codec.decode(Codec.encode(plan), ConversionPlan.class));
        assertNotEquals(plan.digest(), new ConversionPlan(1, source, destination, "PRESERVE_ALL", null,
                List.of(column)).digest());
        assertNotEquals(plan.digest(), new ConversionPlan(1, new ConversionPlan.SourceSchema("orders", 4, "other"),
                destination, "DOWNGRADE_BUSINESS", null, List.of(column)).digest());
        assertEquals("DECIMAL(20,0)", column.requireType());
        var refused = new ConversionPlan.Column("amount", "amount", null, true, "TARGET_TYPE_UNSUPPORTED");
        assertNull(refused.type());
        assertEquals("TARGET_TYPE_UNSUPPORTED", assertThrows(IllegalArgumentException.class, refused::requireType).getMessage());
        assertEquals("CONVERSION_PLAN_VERSION_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                () -> new ConversionPlan(2, source, destination, null, null, List.of(column))).getMessage());
    }
}
