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
    }
}
