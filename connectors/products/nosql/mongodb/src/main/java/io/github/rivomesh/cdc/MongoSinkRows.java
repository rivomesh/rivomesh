package io.github.rivomesh.cdc;

import io.github.rivomesh.api.StatefulTargetProvider.Authority;
import org.bson.*;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.util.Base64;
import java.util.List;

final class MongoSinkRows {
    private MongoSinkRows() {}

    static void validate(TableSchema table, String receiptCollection) {
        table.validate();
        if (table.primaryKey.isEmpty() || !MongoConnections.applicationCollection(table.name)
                || table.name.equals(receiptCollection))
            throw new IllegalArgumentException("MONGODB_TARGET_TABLE_PROFILE_UNSUPPORTED");
        for (var column : table.columns) type(column);
    }

    private static boolean nativeDecimal(TableSchema.Column column) {
        return column.precision > 0 && column.precision <= 34 && column.scale >= -6000 && column.scale <= 6000;
    }

    static String type(TableSchema.Column column) {
        if (column.name.startsWith("$") || column.name.contains(".") || column.name.indexOf(0) >= 0)
            throw new IllegalArgumentException("MONGODB_TARGET_FIELD_UNSUPPORTED");
        return switch (column.type) {
            case BOOLEAN -> "BSON Boolean";
            case INT64 -> "BSON Int64";
            case UINT64 -> "BSON Decimal128";
            case DECIMAL -> nativeDecimal(column) ? "BSON Decimal128" : "BSON String (exact decimal)";
            case FLOAT32, FLOAT64 -> "BSON Double";
            case BYTES, GEOMETRY -> "BSON Binary";
            default -> "BSON String";
        };
    }

    static String key(Authority authority, TableSchema table, List<Cell> cells) {
        return authority.rowKey(table, cells, null).substring(table.id.length() + 1);
    }

    static BsonDocument document(Authority authority, TableSchema table, List<Cell> cells, BsonDocument previous) {
        if (MongoNativeDocument.matches(table)) return MongoNativeDocument.read(cells);
        String id = key(authority, table, cells);
        var row = new BsonDocument();
        for (int i = 0; i < table.columns.size(); i++) {
            var column = table.columns.get(i);
            var cell = cells.get(i);
            if (cell == null) throw new IllegalArgumentException("MONGODB_TARGET_IMAGE_INCOMPLETE");
            if (!cell.present) {
                if (previous == null || !previous.containsKey(column.name))
                    throw new IllegalArgumentException("MONGODB_TARGET_IMAGE_INCOMPLETE");
                row.put(column.name, previous.get(column.name));
            } else if (cell.value == null) {
                if (!column.nullable) throw new IllegalArgumentException("MONGODB_TARGET_IMAGE_INCOMPLETE");
                row.put(column.name, BsonNull.VALUE);
            } else {
                row.put(column.name, value(column, cell.value));
            }
        }
        return new BsonDocument("_id", new BsonString(id)).append("row", row);
    }

    private static BsonValue value(TableSchema.Column column, String value) {
        return switch (column.type) {
            case BOOLEAN -> switch (value) {
                case "true", "1" -> BsonBoolean.TRUE;
                case "false", "0" -> BsonBoolean.FALSE;
                default -> throw new IllegalArgumentException("MONGODB_TARGET_BOOLEAN_INVALID");
            };
            case INT64 -> new BsonInt64(Long.parseLong(value));
            case UINT64 -> new BsonDecimal128(new Decimal128(new BigDecimal(value)));
            case DECIMAL -> nativeDecimal(column) ? new BsonDecimal128(new Decimal128(new BigDecimal(value))) : new BsonString(value);
            case FLOAT32, FLOAT64 -> new BsonDouble(Double.parseDouble(value));
            case BYTES, GEOMETRY -> new BsonBinary(Base64.getDecoder().decode(value));
            default -> new BsonString(value);
        };
    }
}
