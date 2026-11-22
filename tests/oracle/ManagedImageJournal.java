import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import oracle.sql.json.OracleJsonFactory;
import oracle.sql.json.OracleJsonDatum;

/** Demonstrates application-managed changes captured in the same Oracle transaction as bounded full images. */
public final class ManagedImageJournal {
    private static final int CHUNK = 512;
    private static final int VALUE_LIMIT = 32 * 1024;
    private static final List<String> STORES = List.of("BASIC", "SECURE");
    private static final String OWNER = "RIVO_APP.";
    private static final OracleJsonFactory JSON = new OracleJsonFactory();

    public static void main(String[] args) throws Exception {
        String phase = args[1];
        try (Connection db = DriverManager.getConnection(args[0], "C##RIVO_IMAGE_WRITER",
                System.getenv("RM_ORACLE_IMAGE_PASSWORD"))) {
            db.setAutoCommit(false);
            try {
                for (String store : STORES) {
                    String table = OWNER + "RIVO_IMG_" + store;
                    switch (phase) {
                        case "seed" -> change(db, table, store, "SEED", null, 1);
                        case "online" -> {
                            byte[][] first = read(db, table);
                            byte[][] next = change(db, table, store, "MIDDLE", first, 2);
                            assertSourceValue(next, 2);
                            change(db, table, store, "FINAL", next, 3);
                        }
                        case "discard" -> change(db, table, store, "DISCARD", read(db, table), 4);
                        case "offline" -> {
                            byte[][] first = read(db, table);
                            assertSourceValue(first, 3);
                            byte[][] partial = change(db, table, store, "PARTIAL", first, 6);
                            change(db, table, store, "DELETE", partial, 0);
                            change(db, table, store, "NULLS", null, 5);
                        }
                        default -> throw new IllegalArgumentException("Unknown fixture phase");
                    }
                }
                if (phase.equals("discard")) db.rollback();
                else db.commit();
            } catch (Exception | AssertionError failure) {
                db.rollback();
                throw failure;
            }
        }
    }

    private static byte[][] change(Connection db, String table, String store, String event, byte[][] before, int value)
            throws Exception {
        if (value == 0) {
            try (PreparedStatement sql = db.prepareStatement("DELETE FROM " + table + " WHERE ID=1")) {
                if (sql.executeUpdate() != 1) throw new AssertionError("Expected source delete");
            }
        } else if (value == 6) {
            try (PreparedStatement sql = db.prepareStatement("""
                    DECLARE b BLOB; c CLOB;
                    BEGIN
                      SELECT BPAY, CPAY INTO b,c FROM %s WHERE ID=1 FOR UPDATE;
                      DBMS_LOB.WRITE(b,2,2,HEXTORAW('0606'));
                      DBMS_LOB.WRITE(c,1,1,'注');
                      UPDATE %s SET JPAY=JSON(?) WHERE ID=1;
                    END;
                    """.formatted(table,table))) {
                sql.setString(1,"{\"n\":123456789012345678901234567890,\"value\":6}");
                sql.execute();
            }
        } else {
            String statement = before == null ? "INSERT INTO " + table + " (ID,BPAY,CPAY,JPAY) VALUES (1,?,?,JSON(?))"
                    : "UPDATE " + table + " SET BPAY=?,CPAY=?,JPAY=JSON(?) WHERE ID=1";
            try (PreparedStatement sql = db.prepareStatement(statement)) {
                if (value == 5) {
                    sql.setNull(1, java.sql.Types.BLOB);
                    sql.setNull(2, java.sql.Types.CLOB);
                    sql.setString(3, "null");
                } else {
                    String text = ("海𐀁" + value).repeat(300);
                    byte[] bytes = new byte[2100];
                    Arrays.fill(bytes, (byte) value);
                    bytes[0] = 0; bytes[bytes.length - 1] = (byte) 255;
                    sql.setBlob(1, new ByteArrayInputStream(bytes));
                    sql.setClob(2, new StringReader(text));
                    sql.setString(3, "{\"n\":123456789012345678901234567890,\"value\":"+value+"}");
                }
                if (sql.executeUpdate() != 1) throw new AssertionError("Expected single source write");
            }
        }
        byte[][] after = value == 0 ? null : read(db, table);
        if (value != 0) assertSourceValue(after, value);
        frame(db, store, event, "BEFORE", before);
        frame(db, store, event, "AFTER", after);
        return after;
    }

    private static byte[][] read(Connection db, String table) throws Exception {
        try (PreparedStatement sql = db.prepareStatement("SELECT BPAY,CPAY,JPAY FROM " + table + " WHERE ID=1 FOR UPDATE");
             var rows = sql.executeQuery()) {
            if (!rows.next()) throw new AssertionError("Missing source row");
            byte[] blob;
            try (var input = rows.getBinaryStream(1)) {
                blob = input == null ? null : input.readNBytes(VALUE_LIMIT + 1);
            }
            String text;
            try (var reader = rows.getCharacterStream(2)) {
                if (reader == null) text = null;
                else {
                    char[] chars = new char[VALUE_LIMIT + 1];
                    int length = 0;
                    while (length < chars.length) {
                        int got = reader.read(chars, length, chars.length - length);
                        if (got == -1) break;
                        length += got;
                    }
                    text = new String(chars, 0, length);
                }
            }
            OracleJsonDatum json = rows.getObject(3, OracleJsonDatum.class);
            byte[] oson = json == null ? null : json.getBytes();
            byte[][] values = {blob, text == null ? null : text.getBytes(StandardCharsets.UTF_8), oson};
            for (byte[] value : values) if (value != null && value.length > VALUE_LIMIT)
                throw new IllegalArgumentException("Managed image exceeds fixture limit");
            return values;
        }
    }

    private static void assertSourceValue(byte[][] image, int value) {
        if (value == 5) {
            if (image[0] != null || image[1] != null || image[2] == null ||
                    !JSON.createJsonBinaryValue(ByteBuffer.wrap(image[2])).toString().equals("null"))
                throw new AssertionError("Expected SQL NULL LOBs and non-null OSON JSON null");
            return;
        }
        var json = JSON.createJsonBinaryValue(ByteBuffer.wrap(image[2])).asJsonObject();
        String text = value == 6 ? "注" + ("海𐀁3".repeat(300)).substring(1) : ("海𐀁" + value).repeat(300);
        if (image[0].length != 2100 || image[0][0] != 0 || image[0][1] != value || image[0][2099] != (byte) 255
                || !new String(image[1], StandardCharsets.UTF_8).equals(text)
                || json.getInt("value") != value
                || json.get("n").asJsonNumber().bigDecimalValue().compareTo(new BigDecimal("123456789012345678901234567890")) != 0)
            throw new AssertionError("Unexpected source content");
    }

    private static void frame(Connection db, String store, String event, String side, byte[][] image) throws Exception {
        try (PreparedStatement sql = db.prepareStatement("INSERT INTO " + OWNER +
                "RIVO_IMAGE_LOG (STORE,EVENT_ID,SIDE_NAME,COLUMN_NO,PART,IMAGE_STATE,IMAGE_SHA,CHUNK_BYTES) VALUES (?,?,?,?,?,?,?,?)")) {
            for (int column = 0; column < 3; column++) {
                byte[] bytes = image == null ? null : image[column];
                String state = image == null ? "ABSENT" : bytes == null ? "SQL_NULL" : "VALUE";
                String digest = bytes == null ? null : HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
                int parts = bytes == null ? 1 : Math.max(1, (bytes.length + CHUNK - 1) / CHUNK);
                for (int part = 0; part < parts; part++) {
                    sql.setString(1, store);
                    sql.setString(2, event);
                    sql.setString(3, side);
                    sql.setInt(4, column);
                    sql.setInt(5, part);
                    sql.setString(6, state);
                    sql.setString(7, digest);
                    sql.setBytes(8, bytes == null ? null : Arrays.copyOfRange(bytes, part * CHUNK,
                            Math.min(bytes.length, (part + 1) * CHUNK)));
                    sql.addBatch();
                }
            }
            sql.executeBatch();
        }
    }
}
