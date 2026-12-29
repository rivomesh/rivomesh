package io.github.rivomesh.cdc;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Db2 LUW little-endian DATA CAPTURE CHANGES. Input starts at the DMS header.
 * Only ordinary, uncompressed, inline rows of NOT NULL signed integers are supported.
 * Bind physical column order and table identifiers from the catalog before reading.
 */
public final class Db2DmsDecoder {
    private final int space, table, width;
    private final List<Integer> sizes;

    public Db2DmsDecoder(int space, int table, TableSchema schema) {
        if ((space & ~65535) != 0 || (table & ~65535) != 0 || schema.columns.isEmpty())
            throw new IllegalArgumentException("DB2_OBJECT");
        this.space = space;
        this.table = table;
        sizes = schema.columns.stream().map(c -> {
            if (c.nullable || c.type != TableSchema.Type.INT64 || c.sourceType == null)
                throw new IllegalArgumentException("DB2_COLUMN");
            return switch (c.sourceType) {
                case "SMALLINT" -> 2;
                case "INTEGER" -> 4;
                case "BIGINT" -> 8;
                default -> throw new IllegalArgumentException("DB2_COLUMN");
            };
        }).toList();
        width = sizes.stream().mapToInt(Integer::intValue).sum();
    }

    public LogDelivery.Row decode(byte[] payload) {
        if (payload.length < 6) throw invalid();
        var data = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        int code = Byte.toUnsignedInt(payload[1]);
        var first = image(data, code);
        var row = switch (code) {
            case 162, 165 -> new LogDelivery.Row(Change.Operation.INSERT, null, first);
            case 161, 164 -> new LogDelivery.Row(Change.Operation.DELETE, first, null);
            case 163 -> new LogDelivery.Row(Change.Operation.UPDATE, first, image(data, code));
            default -> throw invalid();
        };
        if (data.hasRemaining()) throw invalid();
        return row;
    }

    private List<Cell> image(ByteBuffer data, int code) {
        int base = data.position();
        int header = code == 164 || code == 165 ? 26 : 20;
        if (data.remaining() < header + 8 + width || data.get() != 1
                || Byte.toUnsignedInt(data.get()) != code
                || Short.toUnsignedInt(data.getShort()) != space
                || Short.toUnsignedInt(data.getShort()) != table) throw invalid();
        data.position(base + header);
        int outer = data.get() & 255;
        data.get();
        int length = Short.toUnsignedInt(data.getShort());
        int inner = data.get() & 255;
        data.get();
        int fixed = Short.toUnsignedInt(data.getShort());
        if ((outer != 0 && outer != 16) || inner != 1 || length != width + 8 || fixed != width)
            throw invalid();
        var cells = new ArrayList<Cell>(sizes.size());
        for (int size : sizes) {
            long value = switch (size) {
                case 2 -> data.getShort();
                case 4 -> data.getInt();
                default -> data.getLong();
            };
            cells.add(Cell.value(Long.toString(value)));
        }
        return List.copyOf(cells);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DB2_DMS_UNSUPPORTED_IMAGE");
    }
}
