package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcBucketMaintenance;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Bounds the row evidence while the connector streams opaque native row images. */
final class BucketRows {
    record Row(long key, String image, int size) {}

    private static final int MAX_ROW_BYTES = 256 * 1024;
    static final int MAX_ROWS = 10_000;
    static final long MAX_BYTES = 16L * 1024 * 1024;

    private final int divisor;
    private final int remainder;
    private final int maximumRows;
    private final long maximumBytes;
    private final String errorPrefix;
    private final List<Row> rows = new ArrayList<>();
    private long bytes;

    BucketRows(int divisor, int remainder, int maximumRows, long maximumBytes, String errorPrefix) {
        this.divisor = divisor;
        this.remainder = remainder;
        this.maximumRows = maximumRows;
        this.maximumBytes = maximumBytes;
        this.errorPrefix = errorPrefix;
    }

    void add(JdbcBucketMaintenance.Row row) {
        if (row.key() == null || Math.floorMod(row.key(), divisor) != remainder)
            throw new IllegalStateException(errorPrefix + "ROW_IN_WRONG_BUCKET");
        int size = row.image().getBytes(StandardCharsets.UTF_8).length;
        if (rows.size() >= maximumRows || size > MAX_ROW_BYTES || bytes + size > maximumBytes)
            throw new IllegalStateException(errorPrefix + "ROW_LIMIT");
        rows.add(new Row(row.key(), row.image(), size));
        bytes += size;
    }

    List<Row> rows() { return List.copyOf(rows); }

    long bytes() { return bytes; }
}
