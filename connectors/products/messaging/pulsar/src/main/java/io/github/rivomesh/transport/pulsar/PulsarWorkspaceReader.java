package io.github.rivomesh.transport.pulsar;

import io.github.rivomesh.api.MessageBrowse;
import java.util.List;

/** Inspect a retained ledger entry through the admin API. No consumer or subscription is created. */
public final class PulsarWorkspaceReader implements MessageBrowse {
    private final PulsarTransport.Settings settings;

    public PulsarWorkspaceReader(PulsarTransport.Settings settings) { this.settings = settings; }

    @Override public List<Item> read(Cursor cursor, Guard guard) throws Exception {
        var access = guard.require(cursor);
        PulsarTransport.validate(settings);
        if (!cursor.topic().equals(settings.topic) || settings.dedicatedTopic
                || cursor.partition() >= Math.max(1,settings.partitions)
                || !cursor.position().matches("[0-9]{1,19}:[0-9]{1,19}"))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        String topic = settings.partitions==0 ? cursor.topic() : cursor.topic()+"-partition-"+cursor.partition();
        String[] id = cursor.position().split(":");
        try (var admin = PulsarTransport.admin(settings.adminUrl,settings)) {
            var batch = admin.topics().getMessagesById(topic,Long.parseLong(id[0]),Long.parseLong(id[1]));
            try {
                if (batch.size()>cursor.limit()) throw new IllegalArgumentException("MESSAGE_BATCH_TOO_LARGE");
                var result = batch.stream().map(m->Item.project(m.getMessageId().toString(),m.getPublishTime(),
                        m.getData(),access)).toList();
                if (guard.require(cursor) != access) throw new SecurityException("FORBIDDEN");
                return result;
            } finally {
                batch.forEach(org.apache.pulsar.client.api.Message::release);
            }
        }
    }
}
