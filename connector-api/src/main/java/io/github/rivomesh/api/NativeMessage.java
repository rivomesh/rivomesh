package io.github.rivomesh.api;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** Immutable original, independent of any decoded view or destination receipt.
 * Null key means absent, null payload means tombstone. Empty octets stay present.
 * Timestamps use ISO instants to retain nanoseconds in the existing JSON codec. */
public record NativeMessage(int version, String sourceId, String cursor, Octets key, Octets payload,
                            List<Attribute> headers, List<Attribute> properties, String schemaRef,
                            String eventTime, String expiresAt, Delivery delivery) {
    public NativeMessage {
        if (version != 1) throw new IllegalArgumentException("MESSAGE_ORIGINAL_VERSION");
        require(sourceId, cursor);
        headers = List.copyOf(headers);
        properties = List.copyOf(properties);
        if (eventTime != null) Instant.parse(eventTime);
        if (expiresAt != null) Instant.parse(expiresAt);
        Objects.requireNonNull(delivery);
    }

    public boolean tombstone() { return payload == null; }

    public boolean expiredAt(Instant now) {
        return expiresAt != null && !now.isBefore(Instant.parse(expiresAt));
    }

    /** Canonical text gives content equality without exposing mutable arrays. */
    public record Octets(String base64) {
        public Octets {
            base64 = Base64.getEncoder().encodeToString(Base64.getDecoder().decode(base64));
        }
        public static Octets of(byte[] bytes) { return new Octets(Base64.getEncoder().encodeToString(bytes)); }
        public byte[] bytes() { return Base64.getDecoder().decode(base64); }
        @Override public String toString() { return "[binary]"; }
    }

    public record Attribute(String name, String nativeType, Octets value) {
        public Attribute {
            Objects.requireNonNull(name);
            require(nativeType);
        }
    }

    public enum Contract { RAW, NATIVE, PAYLOAD_ONLY, SCHEMA_AWARE, ENVELOPE, CUSTOM }

    public record Delivery(Contract contract, String orderScope, String transactionScope,
                           String ackPoint, String replay, Long dedupWindowMillis) {
        public Delivery {
            Objects.requireNonNull(contract);
            require(orderScope, transactionScope, ackPoint, replay);
            if (dedupWindowMillis != null && dedupWindowMillis < 0)
                throw new IllegalArgumentException("MESSAGE_DEDUP_WINDOW");
        }
    }

    /** Destination-assigned identity is never substituted for the input cursor. */
    public record Receipt(String sourceId, String cursor, String targetId, String acknowledgement) {
        public Receipt { require(sourceId, cursor, targetId, acknowledgement); }
        public boolean matches(NativeMessage original) {
            return sourceId.equals(original.sourceId) && cursor.equals(original.cursor);
        }
    }

    private static void require(String... fields) {
        for (String field : fields)
            if (field == null || field.isBlank()) throw new IllegalArgumentException("MESSAGE_ORIGINAL_INCOMPLETE");
    }
}
