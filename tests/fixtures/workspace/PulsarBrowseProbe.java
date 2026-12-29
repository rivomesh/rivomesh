import io.github.rivomesh.api.MessageBrowse;
import io.github.rivomesh.transport.pulsar.PulsarTransport;
import io.github.rivomesh.transport.pulsar.PulsarWorkspaceReader;

public class PulsarBrowseProbe {
    public static void main(String[] args) throws Exception {
        var settings = new PulsarTransport.Settings();
        settings.topic = "persistent://public/default/fixture";
        settings.cluster = "standalone";
        settings.serviceUrl = "pulsar://127.0.0.1:6650";
        settings.adminUrl = args[0];
        var reader = new PulsarWorkspaceReader(settings);
        var request = new MessageBrowse.Cursor(settings.topic,0,args[1],1);
        var metadata = reader.read(request,(t,p)->MessageBrowse.Access.METADATA);
        if(metadata.size()!=1 || metadata.getFirst().base64()!=null)throw new AssertionError();
        var records = reader.read(request,(t,p)->MessageBrowse.Access.BODY);
        if(records.size()!=1 || !"Z3JpZA==".equals(records.getFirst().base64()))throw new AssertionError();
        System.out.println("PASS Pulsar metadata and exact message ID");
        settings.topic = "persistent://public/default/ws-boundary";
        try (var client = org.apache.pulsar.client.api.PulsarClient.builder().serviceUrl(settings.serviceUrl)
                .ioThreads(1).listenerThreads(1).build();
             var producer = client.newProducer().topic(settings.topic).enableBatching(false).create()) {
            var probe = new PulsarWorkspaceReader(settings);
            for (int length : new int[]{5999,6000,6001}) {
                byte[] body = new byte[length];
                java.util.Arrays.fill(body,(byte)'x');
                var id = (org.apache.pulsar.client.api.MessageIdAdv) producer.newMessage()
                        .key("private-key").property("private-header","private-value").value(body).send();
                var cursor = new MessageBrowse.Cursor(settings.topic,0,id.getLedgerId()+":"+id.getEntryId(),1);
                var hidden = probe.read(cursor,(t,p)->MessageBrowse.Access.METADATA).getFirst();
                if (hidden.bytes()!=length || hidden.base64()!=null || hidden.clipped()) throw new AssertionError();
                var visible = probe.read(cursor,(t,p)->MessageBrowse.Access.BODY).getFirst();
                if (visible.bytes()!=length || visible.clipped()!=(length>6000) ||
                        !java.util.Arrays.equals(java.util.Arrays.copyOf(body,Math.min(6000,length)),
                                java.util.Base64.getDecoder().decode(visible.base64()))) throw new AssertionError();
                var calls = new java.util.concurrent.atomic.AtomicInteger();
                try {
                    probe.read(cursor,(t,p)->calls.incrementAndGet()==1?MessageBrowse.Access.BODY:MessageBrowse.Access.NONE);
                    throw new AssertionError("Revoked access");
                } catch (SecurityException expected) {
                    if (calls.get()!=2) throw new AssertionError();
                }
            }
        }
        System.out.println("PASS Pulsar bounded body, metadata and in-flight revocation");
    }
}
