package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class GaussDbCnDecodingTest {
    @Test void emitsBothNodeChangesInTheSameCommitAndParsesTextLiterals() throws Exception {
        var decoder = new GaussDbCnDecoding(10);
        assertNull(decoder.accept(frame("BEGIN CSN: 2014 first_lsn: 0/2816A28"), 12));
        assertNull(decoder.accept(frame(insert("orders", "'O''Reilly'")), 13));
        assertNull(decoder.accept(ByteBuffer.allocate(25).put(0, (byte) 'h'), 91000));
        assertNull(decoder.accept(frame(insert("events", "'同步'")), 14));
        var commit = decoder.accept(frame("COMMIT XID: 15504"), 2014);
        assertEquals(2014, commit.csn());
        assertEquals("15504", commit.xid());
        assertEquals(List.of("public.orders", "public.events"), commit.changes().stream().map(GaussDbSqlDecoding.Change::relation).toList());
        assertEquals("O'Reilly", commit.changes().getFirst().columns().getFirst().value());
        assertEquals("同步", commit.changes().getLast().columns().getFirst().value());
        assertEquals("C:\\tmp", GaussDbCnDecoding.textValue("E'C:\\\\tmp'"));
    }

    @Test void rejectsMismatchedCommitOffsetAndInterruptedOrOversizedTransactions() throws Exception {
        var decoder = new GaussDbCnDecoding(1);
        decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"), 20);
        assertEquals("GAUSSDB_CDC_COMMIT_CSN_MISMATCH", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("COMMIT XID: 31"), 21)).getMessage());
        assertEquals("GAUSSDB_CDC_CSN_ORDER_INVALID", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame("BEGIN CSN: 22 first_lsn: 0/15"), 22)).getMessage());
        decoder.accept(frame(insert("orders", "'value'")), 20);
        assertEquals("GAUSSDB_CDC_TRANSACTION_TOO_LARGE", assertThrows(IllegalStateException.class,
                () -> decoder.accept(frame(insert("events", "'value'")), 20)).getMessage());
    }

    @Test void coordinatorStreamRejectsNonUtf8BytesInsteadOfReplacingThem() throws Exception {
        var decoder = new GaussDbCnDecoding(2);
        assertNull(decoder.accept(frame("BEGIN CSN: 20 first_lsn: 0/12"), 20));
        var invalid = ByteBuffer.wrap(new byte[] {(byte) 0xc3, (byte) 0x28});
        assertEquals("GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8", assertThrows(java.io.IOException.class,
                () -> decoder.accept(invalid, 20)).getMessage());
    }

    @Test void coordinatorKeepsNativeArrayLiteralAndDistinguishesSqlNullFromTheStringNull() throws Exception {
        var decoder = new GaussDbCnDecoding(2);
        decoder.accept(frame("BEGIN CSN: 31 first_lsn: 0/12"),30);
        String nativeArray = "[0:2]={\"一\",NULL,\"NULL\"}";
        var fields=java.util.Map.of("table_name","app.orders","op_type","INSERT",
                "columns_name",List.of("label","quoted_array","native_array","absent"),
                "columns_type",List.of("nvarchar2","text[]","_text","nvarchar2"),
                "columns_val",java.util.Arrays.asList("'名''称'","'"+nativeArray+"'",nativeArray,null),
                "old_keys_name",List.of(),"old_keys_type",List.of(),"old_keys_val",List.of());
        decoder.accept(frame(io.github.rivomesh.cdc.Codec.encode(fields)),31);
        var commit=decoder.accept(frame("COMMIT XID: 22"),31);
        var columns=commit.changes().getFirst().columns();
        assertEquals("名'称",columns.get(0).value());
        assertEquals(nativeArray,columns.get(1).value());
        assertEquals(nativeArray,columns.get(2).value());
        assertNull(columns.get(3).value());
    }

    @Test void keepsSnapshotCsnHexDistinctFromDecimalSlotCsnAndUsesTheReplicationPort() {
        assertEquals(2014, GaussDbCnDecoding.csn("2014"));
        assertEquals(2014, GaussDbCnDecoding.snapshotCsn("7DE"));
        assertEquals(-1L, GaussDbCnDecoding.csn("18446744073709551615"));
        assertThrows(IllegalStateException.class, () -> GaussDbCnDecoding.csn("18446744073709551616"));
        assertEquals("jdbc:postgresql://[::1]:8001/irp?sslmode=verify-full",
                GaussDbCnSlots.replicationUrl("jdbc:postgresql://[::1]:8000/irp?sslmode=verify-full", null));
        assertEquals("jdbc:postgresql://cn:9001/irp",
                GaussDbCnSlots.replicationUrl("jdbc:postgresql://cn:8000/irp", 9001));
    }

    private static String insert(String table, String value) {
        return """
                {"table_name":"public.%s","op_type":"INSERT","columns_name":["note"],"columns_type":["text"],
                 "columns_val":["%s"],"old_keys_name":[],"old_keys_type":[],"old_keys_val":[]}
                """.formatted(table, value);
    }

    private static ByteBuffer frame(String text) { return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)); }
}
