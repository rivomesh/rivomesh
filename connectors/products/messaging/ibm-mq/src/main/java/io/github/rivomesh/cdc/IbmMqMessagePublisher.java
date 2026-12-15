package io.github.rivomesh.cdc;

import io.github.rivomesh.transport.ibmmq.IbmMqTransport;

import java.util.List;
import java.util.Set;

/** Persistent MQPUT under syncpoint. The journal advances after successful MQCMIT. */
public final class IbmMqMessagePublisher implements ConfirmedPublisher.InitialProgress {
    private final IbmMqTransport transport;
    private final String identity;
    private final String topic;
    private final String binding;
    private String progress;

    public IbmMqMessagePublisher(String endpoint, String username, String password, String queue, int maxMessageBytes, String topic, String binding, String ca)
            throws Exception {
        this.topic = topic;
        this.binding = binding;
        IbmMqCdcSource.requireDriver();
        try {
            transport = new IbmMqTransport(endpoint, username, password, queue, false, maxMessageBytes, topic != null, ca);
        } catch (IbmMqTransport.Failure failure) {
            throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION");
        }
        try {
            if (topic != null) transport.openTopic(topic);
            identity = signature();
        } catch (Exception failure) {
            try { close(); } catch (Exception closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    public static void probe(String endpoint, String username, String password, String ca) throws Exception {
        IbmMqCdcSource.requireDriver();
        try { IbmMqTransport.probe(endpoint, username, password, ca); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "CONNECTION_PROBE"); }
    }

    private String signature() throws Exception {
        try { return "ibmmq:" + Codec.sha256(Codec.encode(transport.identity()) + (topic == null ? "" : ":" + topic)); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }

    @Override public String identity() { return identity; }

    @Override public boolean requiresProgress() { return topic != null; }
    @Override public boolean requiresOfflineIntroduction() { return false; }
    @Override public String confirmedProgress() { return progress; }

    @Override public void resumeProgress(String saved) throws Exception {
        if (saved == null) return;
        if (topic == null) throw new IllegalStateException("IBM_MQ_UNEXPECTED_RECEIPT");
        transport.verifyReceipt(saved);
        progress = saved;
    }

    @Override public void prepareInitialProgress() throws Exception {
        if (binding == null) throw new IllegalStateException("IBM_MQ_BINDING_REQUIRED");
        String owner = Codec.sha256(Codec.encode(List.of(identity, binding, List.of())));
        if (!transport.verifyOwner(owner) && progress != null)
            throw new IllegalStateException("IBM_MQ_RECEIPT_MISSING");
        if (progress == null) {
            progress = transport.publish(List.of(), owner);
            if (!transport.verifyOwner(owner)) throw new IllegalStateException("IBM_MQ_RECEIPT_MISSING");
        }
    }

    @Override public void prepare(Set<String> destinations) throws Exception { require(destinations); }

    @Override public void require(Set<String> destinations) throws Exception {
        if (!identity.equals(signature())) throw new IllegalStateException("IBM_MQ_TARGET_QUEUE_CHANGED");
    }

    @Override public void publish(List<Message> messages) throws Exception {
        require(Set.of());
        try {
            var bodies = messages.stream().map(message -> message.body).toList();
            if (topic == null) transport.publish(bodies);
            else {
                if (binding == null) throw new IllegalStateException("IBM_MQ_BINDING_REQUIRED");
                if (progress != null) transport.verifyReceipt(progress);
                var hashes = bodies.stream().map(Codec::sha256).toList();
                progress = transport.publish(bodies, Codec.sha256(Codec.encode(List.of(identity, binding, hashes))));
            }
        }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }

    @Override public void close() throws Exception {
        try { transport.close(); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }
}
