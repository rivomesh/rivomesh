package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.TextStreamPublication;
import io.nats.client.Connection;
import io.nats.client.PublishOptions;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One acknowledged publish to a literal subject. No consumer or stream provisioning. */
public final class JetStreamPublication extends TextStreamPublication {
    @Override protected String product() { return JetStreamSourceProvider.PRODUCT; }
    @Override public boolean usesSubject() { return true; }
    @Override protected boolean validStream(String name) { return name.matches("[A-Za-z0-9_-]{1,128}"); }
    @Override protected boolean validSelector(String name) {
        return name.length() <= 128 && name.matches("[A-Za-z0-9_-]+(?:[.][A-Za-z0-9_-]+)*")
                && !name.startsWith("_INBOX.");
    }
    @Override protected void checkPosition(String version) {
        if (!version.matches("[0-9]+:[0-9]+:[0-9]+")) throw invalid();
    }
    @Override protected String command(Item item) {
        return "PUB "+item.expected().get("value").text()+" <payload> · expected stream sequence "+sequence(item);
    }
    private static long sequence(Item item) {
        return Long.parseLong(item.version().substring(item.version().lastIndexOf(':')+1));
    }
    private Connection open(Binding binding) throws Exception {
        if (!resourceHandle(binding.resource()).equals(binding.target().handle())) throw invalid();
        var login=binding.login();
        String token=login.username()==null || login.username().isEmpty() ? login.credential() : null;
        return JetStreamPublisher.connect(new ConnectorProvider.Settings(login.endpoint(),login.username(),
                login.credential(),token,List.of(),Set.of(),binding.brokerCa()==null ? Map.of()
                : Map.of("tlsTrustCertsFilePath",binding.brokerCa()),3000,4000,false));
    }
    private String inspect(Connection connection,String stream,String subject) throws Exception {
        var info=connection.jetStreamManagement().getStreamInfo(stream);
        var config=info.getConfiguration();
        if (config.getNoAck() || !config.getSubjects().contains(subject)) throw invalid();
        var created=info.getCreateTime().toInstant();
        long last=info.getStreamState().getLastSequence();
        if (last<0) throw invalid();
        return created.getEpochSecond()+":"+created.getNano()+":"+last;
    }
    @Override protected String position(Binding binding,String selector) throws Exception {
        try (var connection=open(binding)) {
            return inspect(connection,binding.resource(),selector);
        }
    }
    @Override public Receipt dispatch(Binding binding,Plan plan,String request,String node) throws Exception {
        validateBinding(binding,plan);
        var item=plan.items().getFirst();
        String subject=item.expected().get("value").text();
        try (var connection=open(binding)) {
            if (!item.version().equals(inspect(connection,binding.resource(),subject)))
                return new Receipt(request,plan.id(),node,null,List.of(
                        new Result(item.handle(),State.REJECTED,null,"STREAM_POSITION_CHANGED")),Instant.now());
            var options=PublishOptions.builder().expectedStream(binding.resource())
                    .expectedLastSequence(sequence(item)).messageId("workspace-"+plan.id()).build();
            if (!Instant.now().isBefore(plan.expiresAt())) throw invalid();
            var ack=connection.jetStream().publish(subject,
                    item.proposed().get("value").text().getBytes(StandardCharsets.UTF_8),options);
            if (!binding.resource().equals(ack.getStream()) || ack.getSeqno()<=sequence(item) || ack.isDuplicate())
                throw new IllegalStateException("UNVERIFIED_PUBLICATION");
            return new Receipt(request,plan.id(),node,Long.toString(ack.getSeqno()),
                    List.of(new Result(item.handle(),State.APPLIED,1L,"APPLIED")),Instant.now());
        }
    }
}
