package io.github.rivomesh.transport.pulsar;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;

/** Compact offsets and digests in physical partition order, within the journal's 2048-character limit. */
final class PulsarPartitionCut {
    static final int MAX_PARTITIONS = 30;
    private static final String FORMAT = "PULSAR_PARTITIONS_V1";
    private static final int HASH_BYTES = 32;
    private static final int ENTRY_BYTES = 2 * Long.BYTES + HASH_BYTES;

    record Entry(long ledger, long entry, String digest) {}

    record Cut(String instance, Entry[] entries) {
        String encode() {
            var data = ByteBuffer.allocate(entries.length * ENTRY_BYTES);
            for (Entry receipt : entries) {
                data.putLong(receipt == null ? -1 : receipt.ledger());
                data.putLong(receipt == null ? -1 : receipt.entry());
                data.put(receipt == null ? new byte[HASH_BYTES] : HexFormat.of().parseHex(receipt.digest()));
            }
            return FORMAT + ":" + instance + ":" + Base64.getUrlEncoder().withoutPadding().encodeToString(data.array());
        }
    }

    static Cut decode(String token, int partitions) {
        String[] fields = token.split(":", -1);
        if (fields.length != 3 || !FORMAT.equals(fields[0]) || !validInstance(fields[1]))
            throw new IllegalArgumentException();
        byte[] data = Base64.getUrlDecoder().decode(fields[2]);
        if (data.length != partitions * ENTRY_BYTES) throw new IllegalArgumentException();
        var input = ByteBuffer.wrap(data);
        var entries = new Entry[partitions];
        boolean acknowledged = false;
        for (int partition = 0; partition < partitions; partition++) {
            long ledger = input.getLong(), entry = input.getLong();
            byte[] digest = new byte[HASH_BYTES];
            input.get(digest);
            if (ledger >= 0 && entry >= 0) {
                entries[partition] = new Entry(ledger, entry, HexFormat.of().formatHex(digest));
                acknowledged = true;
            } else if (ledger != -1 || entry != -1 || !Arrays.equals(digest, new byte[HASH_BYTES])) {
                throw new IllegalArgumentException();
            }
        }
        if (!acknowledged) throw new IllegalArgumentException();
        return new Cut(fields[1], entries);
    }

    static boolean validInstance(String instance) {
        return instance != null && instance.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");
    }
}
