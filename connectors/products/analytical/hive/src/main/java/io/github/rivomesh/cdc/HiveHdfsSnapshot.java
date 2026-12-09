package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;

final class HiveHdfsSnapshot {
    record Identity(long id, long inode, String clusterId, String blockPoolId) {}

    private static final Duration TIMEOUT=Duration.ofSeconds(8);
    private static final String OPEN_FILE_CAPTURE="dfs.namenode.snapshot.capture.openfiles";

    private HiveHdfsSnapshot() {}

    static void validate(String location, String origin, String certificate, String reader, Long expectedId) {
        var data=address(location,"hdfs");
        var web=address(origin,"https");
        if(!data.getHost().equalsIgnoreCase(web.getHost()) || !web.getPath().isEmpty()
                || certificate==null||!certificate.matches("[a-f0-9]{64}")
                || reader==null||!reader.matches("[A-Za-z][A-Za-z0-9_-]{0,31}")||expectedId==null||expectedId<0
                || !data.getPath().matches("(/[A-Za-z0-9_-]{1,64}){1,8}/\\.snapshot/[A-Za-z0-9_-]{1,64}/[A-Za-z0-9_-]{1,64}"))
            throw HiveExistingBaseline.fail("SNAPSHOT_SCOPE_INVALID");
    }

    static Identity observe(HiveMaterializer.HdfsBaseline seed)throws Exception {
        var data=address(seed.location(),"hdfs");
        var scope=data.getPath().split("/\\.snapshot/",2);
        var name=scope[1].split("/",2)[0];
        try(var http=HttpClient.newBuilder().connectTimeout(TIMEOUT).followRedirects(HttpClient.Redirect.NEVER).build()) {
            var config=get(http,seed,"/conf?name="+OPEN_FILE_CAPTURE).path("property");
            if(!config.isObject()||!OPEN_FILE_CAPTURE.equals(config.path("key").asText())
                    ||!"true".equals(config.path("value").asText()))
                throw HiveExistingBaseline.fail("OPEN_FILE_CAPTURE_UNCONFIRMED");
            var nativeDefault=get(http,seed,"/conf?name=fs.defaultFS").path("property");
            if(!"fs.defaultFS".equals(nativeDefault.path("key").asText()))
                throw HiveExistingBaseline.fail("SNAPSHOT_AUTHORITY_CHANGED");
            var rpc=address(nativeDefault.path("value").asText(),"hdfs");
            if(rpc.getPort()!=data.getPort()||!sameHost(rpc.getHost(),data.getHost())
                    ||!rpc.getPath().isEmpty()&&!"/".equals(rpc.getPath()))
                throw HiveExistingBaseline.fail("SNAPSHOT_AUTHORITY_CHANGED");
            var jmx=get(http,seed,"/jmx?qry=Hadoop%3Aservice%3DNameNode%2Cname%3DNameNodeInfo").path("beans");
            if(!jmx.isArray()||jmx.size()!=1)throw HiveExistingBaseline.fail("SNAPSHOT_AUTHORITY_CHANGED");
            var node=jmx.get(0);
            String cluster=node.path("ClusterId").asText(),blocks=node.path("BlockPoolId").asText();
            if(!"3.4.2".equals(node.path("SoftwareVersion").asText())
                    ||!cluster.matches("CID-[A-Za-z0-9.-]{1,100}")||!blocks.matches("BP-[A-Za-z0-9.-]{1,180}"))
                throw HiveExistingBaseline.fail("SNAPSHOT_AUTHORITY_CHANGED");
            var snapshots=get(http,seed,"/webhdfs/v1"+scope[0]+"?op=GETSNAPSHOTLIST&user.name="+seed.reader()).path("SnapshotList");
            if(!snapshots.isArray()||snapshots.size()>256)throw HiveExistingBaseline.fail("SNAPSHOT_CATALOG_INVALID");
            Identity match=null;
            for(var entry:snapshots){
                var attributes=entry.path("dirStatus");
                if(!name.equals(attributes.path("pathSuffix").textValue()))continue;
                var id=entry.path("snapshotID");
                var inode=attributes.path("fileId");
                if(match!=null||!(scope[0]+"/.snapshot/"+name).equals(entry.path("fullPath").textValue())
                        ||!"ACTIVE".equals(entry.path("deletionStatus").textValue())
                        ||!"DIRECTORY".equals(attributes.path("type").textValue())
                        ||!id.isIntegralNumber()||!inode.isIntegralNumber()||!id.canConvertToLong()||!inode.canConvertToLong()
                        ||id.longValue()!=seed.snapshotId()||inode.longValue()<=0)
                    throw HiveExistingBaseline.fail("SNAPSHOT_ID_CHANGED");
                match=new Identity(id.longValue(),inode.longValue(),cluster,blocks);
            }
            if(match==null)throw HiveExistingBaseline.fail("SNAPSHOT_ID_CHANGED");
            return match;
        }
    }

    private static boolean sameHost(String first,String second){
        return first.equalsIgnoreCase(second)
                ||"localhost".equalsIgnoreCase(first)&&"127.0.0.1".equals(second)
                ||"localhost".equalsIgnoreCase(second)&&"127.0.0.1".equals(first);
    }

    private static URI address(String value,String scheme){
        try {
            var uri=URI.create(value);
            if(!scheme.equals(uri.getScheme())||uri.getHost()==null||uri.getPort()<1||uri.getPort()>65535
                    ||uri.getUserInfo()!=null||uri.getFragment()!=null||uri.getQuery()!=null
                    ||!uri.getRawPath().equals(uri.getPath()))throw new IllegalArgumentException();
            return uri;
        }catch(RuntimeException invalid){throw HiveExistingBaseline.fail("SNAPSHOT_SCOPE_INVALID");}
    }

    private static JsonNode get(HttpClient client,HiveMaterializer.HdfsBaseline seed,String path)throws Exception {
        var request=HttpRequest.newBuilder(URI.create(seed.webHdfsOrigin()+path)).timeout(TIMEOUT)
                .header("Accept","application/json").GET().build();
        var pending=client.sendAsync(request,response->new BoundedHttpBody(128 * 1024, "RABBIT_RECEIPT_MANAGEMENT_RESPONSE_LIMIT"));
        try{
            var response=pending.get(TIMEOUT.toMillis(),TimeUnit.MILLISECONDS);
            if(response.statusCode()!=200||!response.headers().firstValue("Content-Type").orElse("").startsWith("application/json"))
                throw HiveExistingBaseline.fail("SNAPSHOT_CATALOG_UNAVAILABLE");
            var peer=response.sslSession().orElseThrow(() -> new SSLException("Missing HDFS TLS peer")).getPeerCertificates()[0];
            if(!seed.namenodeCertificateSha256().equals(Codec.sha256(peer.getEncoded())))
                throw HiveExistingBaseline.fail("SNAPSHOT_AUTHORITY_CHANGED");
            var document=Codec.JSON.readTree(response.body());
            if(document==null||!document.isObject())throw new IOException("Unreadable snapshot evidence");
            return document;
        }catch(InterruptedException stopped){
            pending.cancel(true);Thread.currentThread().interrupt();throw stopped;
        }catch(java.util.concurrent.TimeoutException|java.util.concurrent.ExecutionException|IOException unavailable){
            pending.cancel(true);
            throw new io.github.rivomesh.SyncFailure("HIVE_HDFS_BASELINE_SNAPSHOT_CATALOG_UNAVAILABLE","TARGET_PREPARE",true,
                    "HDFS snapshot evidence temporarily unavailable",unavailable,null,0,null);
        }
    }
}
