package io.github.rivomesh.api;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;

/** The server supplies a fresh authorization check, never a client-provided role or consumer group. */
public interface MessageBrowse {
    /** Optional capability of an installed source. The server supplies the saved login and scope. */
    interface Factory {
        Cursor example();
        MessageBrowse browser(MessageSourceProvider.Settings settings, Cursor cursor);
    }

    enum Access { NONE, METADATA, BODY }

    interface Guard {
        Access access(String topic, int partition);

        default Access require(Cursor cursor) {
            Access current = access(cursor.topic(), cursor.partition());
            if (current == null || current == Access.NONE) throw new SecurityException("FORBIDDEN");
            return current;
        }
    }

    record Cursor(String topic, int partition, String position, int limit) {
        public Cursor {
            if (topic == null || topic.isBlank() || topic.length()>512 || partition<0 || position==null
                    || position.isBlank() || position.length()>256 || limit<1 || limit>25)
                throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        }
    }

    record Item(String position, long timestamp, int bytes, String base64, boolean clipped) {
        public static Item project(String position, long timestamp, byte[] value, Access access) {
            if (access == null || access == Access.NONE) throw new SecurityException("FORBIDDEN");
            int length = value == null ? -1 : value.length;
            boolean expose = length >= 0 && access == Access.BODY;
            boolean clipped = expose && length > 6000;
            return new Item(position, timestamp, length, expose ? Base64.getEncoder().encodeToString(
                    clipped ? Arrays.copyOf(value,6000) : value) : null, clipped);
        }
        @Override public String toString() { return "Message at " + position; }
    }

    List<Item> read(Cursor cursor, Guard guard) throws Exception;
}
