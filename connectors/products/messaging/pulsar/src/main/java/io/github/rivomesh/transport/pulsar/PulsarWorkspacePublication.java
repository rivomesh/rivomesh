package io.github.rivomesh.transport.pulsar;

import io.github.rivomesh.api.TextStreamPublication;
import io.github.rivomesh.cdc.PulsarSourceProvider;
import org.apache.pulsar.client.api.MessageIdAdv;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Observe a retained topic, send one unbatched entry and verify the broker receipt without a consumer. */
public final class PulsarWorkspacePublication extends TextStreamPublication {
    @Override protected String product() { return "PULSAR"; }
    @Override public Selector selector() { return Selector.PARTITION; }
    @Override public boolean usesSourceSettings() { return true; }
    @Override protected boolean validStream(String name) { return PulsarTransport.Settings.configuredTopic(name); }
    @Override protected boolean validSelector(String name) { return name.matches("0|[1-9][0-9]{0,5}"); }
    @Override protected void checkPosition(String version) {
        if (!version.matches("[a-f0-9]{64}")) throw invalid();
    }
    @Override protected String command(Item item) {
        return "PRODUCE partition "+item.expected().get("value").text()+" <payload>";
    }

    private record Observation(String physical,String version) {}
    private Observation observe(PulsarTransport.Settings settings,String topic,String selector) throws Exception {
        try (var admin=PulsarTransport.admin(settings.adminUrl,settings)) {
            var topics=admin.topics();
            int part=Integer.parseInt(selector);
            String namespace=topic.substring("persistent://".length(),topic.lastIndexOf('/'));
            var names=topics.getList(namespace);
            if (!names.contains(topic) && !names.contains(topic+"-partition-"+part)) throw invalid();
            int count=topics.getPartitionedTopicMetadata(topic).partitions;
            if (count<0 || part>=Math.max(1,count)) throw invalid();
            String physical=count==0?topic:topic+"-partition-"+part;
            if (!names.contains(physical) || !(topics.getLastMessageId(physical) instanceof MessageIdAdv tail)
                    || tail.getLedgerId()<0) throw invalid();
            String identity=settings.cluster+"/"+physical+"/"+count+"/"+tail.getLedgerId()+":"+tail.getEntryId();
            return new Observation(physical,java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(identity.getBytes(StandardCharsets.UTF_8))));
        }
    }
    @Override protected String position(Binding binding,String selector) throws Exception {
        return observe(PulsarSourceProvider.workspaceSettings(binding.messageSettings()),binding.resource(),selector).version();
    }

    private boolean verified(PulsarTransport.Settings settings,String topic,MessageIdAdv id,byte[] payload) {
        try (var admin=PulsarTransport.admin(settings.adminUrl,settings)) {
            var batch=admin.topics().getMessagesById(topic,id.getLedgerId(),id.getEntryId());
            try {
                return batch.size()==1 && Arrays.equals(batch.getFirst().getData(),payload);
            } finally {
                batch.forEach(org.apache.pulsar.client.api.Message::release);
            }
        } catch (Exception unavailable) {
            return false;
        }
    }

    @Override public Receipt dispatch(Binding binding,Plan plan,String request,String node) throws Exception {
        validateBinding(binding,plan);
        var item=plan.items().getFirst();
        var settings=PulsarSourceProvider.workspaceSettings(binding.messageSettings());
        var observed=observe(settings,binding.resource(),item.expected().get("value").text());
        if (!item.version().equals(observed.version()))
            return new Receipt(request,plan.id(),node,null,List.of(
                    new Result(item.handle(),State.REJECTED,null,"STREAM_POSITION_CHANGED")),Instant.now());
        byte[] payload=item.proposed().get("value").text().getBytes(StandardCharsets.UTF_8);
        try (var client=PulsarTransport.client(settings);
             var producer=client.newProducer().topic(observed.physical()).producerName("rivomesh-ws-"+plan.id())
                     .enableBatching(false).enableChunking(false).sendTimeout(8,TimeUnit.SECONDS).create()) {
            if (!Instant.now().isBefore(plan.expiresAt())) throw invalid();
            if (!(producer.send(payload) instanceof MessageIdAdv id) || id.getLedgerId()<0 || id.getEntryId()<0)
                throw new IllegalStateException("UNVERIFIED_PUBLICATION");
            var state=verified(settings,observed.physical(),id,payload)?State.APPLIED:State.COMMITTED_READBACK_FAILED;
            return new Receipt(request,plan.id(),node,id.getLedgerId()+":"+id.getEntryId(),
                    List.of(new Result(item.handle(),state,1L,state.name())),Instant.now());
        }
    }
}
