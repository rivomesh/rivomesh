package io.github.rivomesh.cdc;

import io.github.rivomesh.transport.ibmmq.IbmMqTransport;

import java.util.List;
import java.util.Set;

/** Persistent MQPUT under syncpoint. The journal advances after successful MQCMIT. */
public final class IbmMqMessagePublisher implements ConfirmedPublisher {
    private final IbmMqTransport transport;
    private final String identity;

    public IbmMqMessagePublisher(String endpoint, String username, String password, String queue, int maxMessageBytes)
            throws Exception {
        IbmMqCdcSource.requireDriver();
        try {
            transport = new IbmMqTransport(endpoint, username, password, queue, false, maxMessageBytes);
        } catch (IbmMqTransport.Failure failure) {
            throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION");
        }
        try {
            identity = signature();
        } catch (Exception failure) {
            try { close(); } catch (Exception closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    public static void probe(String endpoint, String username, String password) throws Exception {
        IbmMqCdcSource.requireDriver();
        try { IbmMqTransport.probe(endpoint, username, password); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "CONNECTION_PROBE"); }
    }

    private String signature() throws Exception {
        try { return "ibmmq:" + Codec.sha256(Codec.encode(transport.identity())); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }

    @Override public String identity() { return identity; }

    @Override public void prepare(Set<String> destinations) throws Exception { require(destinations); }

    @Override public void require(Set<String> destinations) throws Exception {
        if (!identity.equals(signature())) throw new IllegalStateException("IBM_MQ_TARGET_QUEUE_CHANGED");
    }

    @Override public void publish(List<Message> messages) throws Exception {
        require(Set.of());
        try { transport.publish(messages.stream().map(message -> message.body).toList()); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }

    @Override public void close() throws Exception {
        try { transport.close(); }
        catch (IbmMqTransport.Failure failure) { throw IbmMqCdcSource.translated(failure, "MESSAGE_PUBLICATION"); }
    }
}
