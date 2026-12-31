package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.RowValues;
import io.github.rivomesh.cdc.TableSchema.Type;

import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Frozen column binding. Only referenced cells are required in a partial image. */
public record RoutingField(int index, Type type, int precision, int scale) {
    public RoutingField {
        switch (type) {
            case INT64, UINT64, BOOLEAN, STRING, BYTES, DATE, DATETIME, TIMESTAMP -> {}
            case DECIMAL -> RowValues.exactNumber(type, precision, scale, "0");
            default -> throw new IllegalArgumentException("ROUTE_FIELD_TYPE_UNSUPPORTED");
        }
    }

    public String read(List<Cell> row) {
        Cell cell = row.get(index);
        if (cell == null || !cell.present) throw new IllegalArgumentException("ROUTE_FIELD_MISSING");
        return cell.value == null ? null : canonical(cell.value);
    }

    public String canonical(String value) {
        if (value == null) throw new IllegalArgumentException("ROUTE_LITERAL_REQUIRED");
        try {
            return switch (type) {
                case INT64, UINT64, DECIMAL -> RowValues.exactNumber(type, precision, scale, value).toPlainString();
                case BOOLEAN -> switch (value) {
                    case "1", "true" -> "true";
                    case "0", "false" -> "false";
                    default -> throw new IllegalArgumentException();
                };
                case STRING -> {
                    if (!UTF_8.newEncoder().canEncode(value)) throw new IllegalArgumentException();
                    yield value;
                }
                case BYTES -> Base64.getEncoder().encodeToString(Base64.getDecoder().decode(value));
                case DATE -> LocalDate.parse(value).toString();
                case DATETIME -> LocalDateTime.parse(value.replace(' ', 'T')).toString();
                case TIMESTAMP -> OffsetDateTime.parse(value.replace(' ', 'T')).toInstant().toString();
                default -> throw new IllegalStateException("ROUTE_FIELD_TYPE_UNSUPPORTED");
            };
        } catch (IllegalArgumentException | ArithmeticException | DateTimeException invalid) {
            throw new IllegalArgumentException("ROUTE_VALUE_INVALID");
        }
    }

    byte[] bytes(String canonical) {
        return type == Type.BYTES ? Base64.getDecoder().decode(canonical) : canonical.getBytes(UTF_8);
    }

    int compare(String left, String right) {
        return switch (type) {
            case INT64, UINT64, DECIMAL -> new BigDecimal(left).compareTo(new BigDecimal(right));
            case DATE -> LocalDate.parse(left).compareTo(LocalDate.parse(right));
            case DATETIME -> LocalDateTime.parse(left).compareTo(LocalDateTime.parse(right));
            case TIMESTAMP -> Instant.parse(left).compareTo(Instant.parse(right));
            default -> Arrays.compareUnsigned(bytes(left), bytes(right));
        };
    }
}
