package io.github.rivomesh.acceptance;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.*;
import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Actual MySQL source, PostgreSQL/Hive targets, journal and fat-JAR worker processes. */
public final class HivePipelineAcceptance {
    static final String JAR=Path.of("/project").resolve(System.getenv()
            .getOrDefault("RIVOMESH_TEST_ARTIFACT","runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")).toString();
    static final boolean METASTORE_FAILOVER="true".equals(System.getenv("RIVOMESH_HIVE_METASTORE_FAILOVER"));
    static final boolean CATALOG_FAILOVER="true".equals(System.getenv("RIVOMESH_HIVE_CATALOG_FAILOVER"));
    static final boolean SERVER2_REPLACEMENT=Boolean.parseBoolean(System.getenv("RIVOMESH_HIVE_SERVER2_REPLACEMENT"));
    static final boolean METASTORE_TLS=Boolean.parseBoolean(System.getenv("RIVOMESH_HIVE_INTERNAL_METASTORE_TLS"));
    static final boolean HDFS_HA="true".equals(System.getenv("RIVOMESH_HIVE_HDFS_HA"));
    static final boolean TLS="true".equals(System.getenv("RIVOMESH_HIVE_TLS"));

    static String hiveUrl(String host){
        return "jdbc:hive2://"+host+":10000/default;auth=noSasl"+(TLS?";ssl=true":"");
    }

    static void rejectedCertificate(String host)throws Exception{
        try(HiveSqlClient client=new HiveSqlClient(hiveUrl(host),"hive","",10,4096,4096)){
            client.query("SELECT 1");
            throw new AssertionError("Hive TLS accepted a certificate outside the verified identity");
        }catch(Exception failure){
            for(Throwable cause=failure;cause!=null;cause=cause.getCause()){
                if(cause instanceof javax.net.ssl.SSLHandshakeException
                        ||cause instanceof java.security.cert.CertificateException)return;
            }
            throw failure;
        }
    }
    static void metastoreTlsHandshake(String endpoint,String expected,boolean trusted)throws Exception{
        var context=javax.net.ssl.SSLContext.getInstance("TLS");
        javax.net.ssl.TrustManager[] trust=null;
        if(trusted){
            var store=java.security.KeyStore.getInstance("JKS");
            try(var input=Files.newInputStream(Path.of("/metastore-tls/trust.jks"))){
                store.load(input,"changeit".toCharArray());
            }
            var trustManager=javax.net.ssl.TrustManagerFactory.getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
            trustManager.init(store);
            trust=trustManager.getTrustManagers();
        }
        context.init(null,trust,null);
        try(var plain=new java.net.Socket()){
            plain.connect(new java.net.InetSocketAddress(endpoint,9083),4000);
            plain.setSoTimeout(4000);
            try(var tls=(javax.net.ssl.SSLSocket)context.getSocketFactory().createSocket(plain,expected,9083,true)){
                var parameters=tls.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                tls.setSSLParameters(parameters);
                tls.startHandshake();
            }
        }
    }

    static void requireMetastoreTlsRefusal(boolean trusted,String expected)throws Exception{
        try{
            metastoreTlsHandshake("metastore",expected,trusted);
            throw new AssertionError("Metastore accepted unintended endpoint identity");
        }catch(javax.net.ssl.SSLHandshakeException refused){
            for(Throwable cause=refused;cause!=null;cause=cause.getCause()){
                if(cause instanceof java.security.cert.CertificateException)return;
            }
            throw refused;
        }
    }

    final Path directory=Paths.get(System.getenv("RIVOMESH_HIVE_DIR"));
    final String id="hive_"+UUID.randomUUID().toString().replace("-","").substring(0,20);
    final PipelineConfig config=new PipelineConfig();
    Path configuration;
    Process worker;
    int starts;
    interface Condition{boolean ready()throws Exception;}
    static void require(boolean condition,String message){if(!condition)throw new AssertionError(message);}
    void await(Condition condition)throws Exception{long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(600);String last=null;while(System.nanoTime()<end){try{if(condition.ready())return;}catch(Exception failure){last=failure.getClass().getName();}Thread.sleep(1000);}throw new AssertionError("Timed out waiting for real pipeline; last="+last);}
    void source(String statement)throws Exception{try(Connection connection=JdbcConnections.open("com.mysql.cj.jdbc.Driver","jdbc:mysql://mysql:3306/?useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=3000&socketTimeout=10000","root","Sync@Test123");Statement sql=connection.createStatement()){sql.execute(statement);}}
    Connection postgres()throws Exception{return JdbcConnections.open("org.postgresql.Driver","jdbc:postgresql://postgres:5432/sync_test?connectTimeout=3&socketTimeout=10","sync_test","Sync@Test123");}
    void pg(String statement)throws Exception{try(Connection connection=postgres();Statement sql=connection.createStatement()){sql.execute(statement);}}
    long pgCount(String table)throws Exception{try(Connection connection=postgres();Statement sql=connection.createStatement();ResultSet rows=sql.executeQuery("SELECT count(*) FROM "+Sql.pg(id+"_pg")+"."+Sql.pg(table))){rows.next();return rows.getLong(1);}}
    String analyticalTable(String source){
        return "items".equals(source)?HiveRows.q(id+"_history")+"."+HiveRows.q("orders")
                :HiveRows.q(id+"_copy")+"."+HiveRows.q(source);
    }
    long hiveCount(String table)throws Exception{PipelineConfig.Target target=config.targets.get(0);try(HiveSqlClient sql=new HiveSqlClient(target.url,target.username,target.password,300,4*1024*1024,16*1024*1024)){return Long.parseLong(sql.query("SELECT count(*) AS n FROM "+analyticalTable(table)).get(0).get("n"));}}
    Journal.Subscription subscription(JdbcJournal journal,String id)throws Exception{return journal.subscriptions().stream().filter(item->item.id.equals(id)).findFirst().get();}

    String nativeReceipt(JdbcPublicationStore store)throws Exception{
        String progress=store.progress();
        require(progress!=null&&progress.matches("HIVE_RECEIPT_V1:[a-f0-9]{32}:[a-f0-9]{64}:[a-f0-9]{64}"),
                "Original Hive progress has no receipt identity");
        return progress;
    }

    String verifyNativeReceipts(String generation,String... receipts)throws Exception{
        PipelineConfig.Target target=config.targets.get(0);
        String root=HiveRows.q(target.metadataSchema)+"."+HiveRows.q("rm_hive_"+Codec.sha256(id+":hive").substring(0,48));
        String owner="rivomesh:"+Codec.sha256(id+":hive:"+generation)+":"+config.fingerprint();
        Map<String,String> expected=new LinkedHashMap<>();
        String resource=receipts[0].split(":")[1];
        for(String receipt:receipts){
            String[] fields=receipt.split(":");
            require(resource.equals(fields[1])&&expected.put(fields[2],fields[3])==null,
                    "Hive receipts do not identify distinct batches on the original resource");
        }
        List<String> ids=new ArrayList<>();
        for(String receipt:expected.keySet())ids.add("'"+receipt+"'");
        try(HiveSqlClient sql=new HiveSqlClient(target.url,target.username,target.password,300,4*1024*1024,16*1024*1024)){
            Map<String,String> properties=new HashMap<>();
            for(Map<String,String> row:sql.query("SHOW TBLPROPERTIES "+root))
                properties.put(row.get("prpt_name"),row.get("prpt_value"));
            require(owner.equals(properties.get("rivomesh.owner"))&&resource.equals(properties.get("rivomesh.resource"))
                    &&"true".equals(properties.get("transactional"))&&"default".equals(properties.get("transactional_properties")),
                    "Hive native table ownership or ACID resource changed");
            Set<String> found=new HashSet<>();
            for(Map<String,String> row:sql.query("SELECT id,hash,payload FROM "+root+
                    " WHERE kind='RECEIPT' AND id IN ("+String.join(",",ids)+")")){
                String id=row.get("id"),hash=row.get("hash");
                require(hash!=null&&hash.equals(expected.get(id))&&"".equals(row.get("payload")),
                        "Exact Hive native batch receipt changed");
                found.add(id);
            }
            require(found.equals(expected.keySet()),"Hive native batch receipt is missing");
            for(Map<String,String> row:sql.query("DESCRIBE FORMATTED "+root)){
                String key=row.get("col_name"),location=row.get("data_type");
                if(key!=null&&"Location:".equals(key.trim())&&location!=null&&!location.isBlank())
                    return Codec.sha256(owner+"\n"+resource+"\n"+location.trim());
            }
            throw new AssertionError("Hive metadata warehouse location is missing");
        }
    }

    void phase(String phase)throws Exception{System.out.println("HIVE_PIPELINE_PHASE: "+phase);Files.write(directory.resolve(phase+".request"),new byte[]{1});await(()->Files.exists(directory.resolve(phase+".done")));}
    void start()throws Exception{worker=new ProcessBuilder("java","-Xmx256m","-jar",JAR,"run",configuration.toString()).redirectErrorStream(true).redirectOutput(directory.resolve("worker-"+(++starts)+".log").toFile()).start();}
    void kill()throws Exception{if(worker!=null){worker.destroyForcibly();require(worker.waitFor(20,TimeUnit.SECONDS),"Worker SIGKILL was not confirmed");worker=null;}}
    void command(String... arguments)throws Exception{List<String> args=new ArrayList<>(Arrays.asList("java","-Xmx128m","-jar",JAR));args.addAll(Arrays.asList(arguments));Process operation=new ProcessBuilder(args).redirectErrorStream(true).redirectOutput(directory.resolve("command-"+UUID.randomUUID()+".log").toFile()).start();require(operation.waitFor(180,TimeUnit.SECONDS),"CLI operation did not finish");require(operation.exitValue()==0,"CLI operation failed");}
    void insert(int value)throws Exception{source("INSERT INTO "+Sql.quoteCatalogIdentifier("MYSQL", id)+".items(id,u,amount,payload,bytes,base_value) SELECT "+value+",u,amount,payload,bytes,"+(value*10)+" FROM "+Sql.quoteCatalogIdentifier("MYSQL", id)+".items WHERE id=3");}
    void configure()throws Exception{
        Files.createDirectories(directory);Files.setPosixFilePermissions(directory,PosixFilePermissions.fromString("rwx------"));config.pipelineId=id;config.nodeId="worker";config.source.clusterId=id;config.source.host="mysql";config.source.database=id;config.source.username="root";config.source.password="Sync@Test123";config.source.serverId=991716;config.databases=Collections.singletonList(id);config.chunkSize=1;config.pollIntervalMillis=100;config.retryDelayMillis=300;config.leaseMillis=15000;config.heartbeatMillis=300;config.journal.path=directory.resolve("journal").toString();config.journal.maxBytes=128*1024*1024;
        PipelineConfig.Target hive=new PipelineConfig.Target();hive.id="hive";hive.setProductId("HIVE");hive.url=hiveUrl("hive");hive.username="hive";hive.password="";hive.metadataSchema=id+"_meta";hive.mappings.put(id,id+"_copy");hive.tableRoutes=List.of(new TableRouting.Rule(id,"items",id+"_history","orders"));hive.setLegacyAnalyticalGroup("hive", Codec.JSON.createObjectNode().put("acknowledgeIndexOmission",true).put("queryTimeoutSeconds",300));config.targets.add(hive);
        PipelineConfig.Target pg=new PipelineConfig.Target();pg.id="postgres";pg.product=TargetProduct.fromName("POSTGRESQL");pg.url="jdbc:postgresql://postgres:5432/sync_test?connectTimeout=3&socketTimeout=10";pg.username="sync_test";pg.password="Sync@Test123";pg.metadataSchema=id+"_pg_meta";pg.mappings.put(id,id+"_pg");config.targets.add(pg);config.validate();config.prepareLocalDirectory();configuration=directory.resolve("task.yml");Files.write(configuration,new ObjectMapper(new YAMLFactory()).writeValueAsBytes(config));Files.setPosixFilePermissions(configuration,PosixFilePermissions.fromString("rw-------"));
    }
    void verifyTypes()throws Exception{
        PipelineConfig.Target target=config.targets.get(0);try(HiveSqlClient sql=new HiveSqlClient(target.url,target.username,target.password,300,4*1024*1024,16*1024*1024)){
            Map<String,String> row=sql.query("SELECT CAST(u AS STRING) AS u,CAST(amount AS STRING) AS amount,payload,bytes,calc FROM "+analyticalTable("items")+" WHERE id=1").get(0);require(row.get("u").equals("18446744073709551615"),"Hive unsigned precision lost");require(row.get("amount").equals("12345678901234567890123456789012345.123456789012345678901234567890"),"Hive decimal precision lost");require(row.get("payload").contains("18446744073709551615"),"Hive JSON precision lost");require(row.get("bytes").equals("AP+A"),"Hive binary encoding changed");require(row.get("calc").equals("14"),"Hive generated value changed");
        }
        try(Connection connection=postgres();Statement sql=connection.createStatement();ResultSet rows=sql.executeQuery("SELECT u::text,amount::text,payload->>'n',encode(bytes,'hex'),calc FROM "+Sql.pg(id+"_pg")+".items WHERE id=1")){require(rows.next()&&rows.getString(1).equals("18446744073709551615")&&rows.getString(3).equals("18446744073709551615")&&rows.getString(4).equals("00ff80")&&rows.getLong(5)==14,"PostgreSQL fan-out types changed");}
    }
    void run()throws Exception{
        if(TLS){rejectedCertificate("hive-wrong-host");System.out.println("HIVE_TLS_HOSTNAME_REJECTED");}
        if(METASTORE_TLS){
            metastoreTlsHandshake("metastore","metastore",true);
            requireMetastoreTlsRefusal(false,"metastore");
            requireMetastoreTlsRefusal(true,"untrusted-metastore-host");
            System.out.println("HIVE_METASTORE_TLS_IDENTITY_ACCEPTED: trusts the original metastore and rejects untrusted or mismatched certificates");
        }
        configure();source("CREATE DATABASE "+Sql.quoteCatalogIdentifier("MYSQL", id));String items=Sql.quoteCatalogIdentifier("MYSQL", id)+".items",duplicates=Sql.quoteCatalogIdentifier("MYSQL", id)+".duplicates";
        try{
            source("CREATE TABLE "+items+" (id BIGINT PRIMARY KEY,u BIGINT UNSIGNED,amount DECIMAL(65,30),payload JSON,bytes VARBINARY(100),base_value INT,calc INT GENERATED ALWAYS AS (base_value*2) STORED,UNIQUE KEY uq_base(base_value)) ENGINE=InnoDB");source("CREATE TABLE "+duplicates+" (value INT,payload JSON) ENGINE=InnoDB");source("INSERT INTO "+items+"(id,u,amount,payload,bytes,base_value) VALUES(1,18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,JSON_OBJECT('n',CAST(18446744073709551615 AS UNSIGNED)),0x00ff80,7)");source("INSERT INTO "+duplicates+" VALUES(7,JSON_OBJECT('same',true)),(7,JSON_OBJECT('same',true))");command("check",configuration.toString());
            Map<String,Object> review=PipelineEngine.check(config);List<?> plans=(List<?>)review.get("hiveIndexPlans");require(plans!=null&&plans.size()==2,"Native check omitted Hive per-table plans");boolean reviewedUnique=false;
            for(Object entry:plans){Map<?,?> item=(Map<?,?>)entry;HiveIndexPlan plan=(HiveIndexPlan)item.get("plan");for(HiveIndexPlan.Decision decision:plan.decisions)if(decision.sourceUnique&&!decision.sourceName.equals("PRIMARY")){require("OMIT_BY_ACKNOWLEDGEMENT".equals(decision.action),"Native source UNIQUE reported a fake target index");reviewedUnique=true;}if(String.valueOf(item.get("table")).endsWith(".items"))require("STRING".equals(((Map<?,?>)item.get("columnStorage")).get("amount")),"Wide source decimal plan lost storage disclosure");}
            require(reviewedUnique,"Actual MySQL UNIQUE was not discovered/reviewed");
            try(JdbcJournal journal=new JdbcJournal(config.journalSettings())){
                JdbcPublicationStore publication=new JdbcPublicationStore(journal,"hive",null);
                start();await(()->pgCount("items")==1&&hiveCount("items")==1&&hiveCount("duplicates")==2);verifyTypes();System.out.println("HIVE_PIPELINE_SNAPSHOT_ACCEPTED");String generation=(String)journal.status().get("generation"),snapshot=journal.snapshot("source",TableSchema.identity(id,"","items")).snapshotId;
                source("UPDATE "+items+" SET id=3,base_value=9 WHERE id=1");source("DELETE FROM "+duplicates+" LIMIT 1");await(()->pgCount("duplicates")==1&&hiveCount("duplicates")==1);await(()->subscription(journal,"hive").acknowledged==((Number)journal.status().get("lastSequence")).longValue());
                String original=nativeReceipt(publication),ownership=verifyNativeReceipts(generation,original);
                long originalSequence=subscription(journal,"hive").acknowledged;
                System.out.println("HIVE_PIPELINE_CDC_ACCEPTED");
                if(CATALOG_FAILOVER||METASTORE_FAILOVER||HDFS_HA){
                    String phase=CATALOG_FAILOVER?"catalog-failover":HDFS_HA?"hdfs-ha":"metastore-failover";
                    phase(phase);
                    if(METASTORE_TLS&&METASTORE_FAILOVER){
                        metastoreTlsHandshake("metastore-secondary","metastore-secondary",true);
                        System.out.println("HIVE_METASTORE_TLS_SECONDARY_ACCEPTED");
                    }
                    insert(4);
                }else{
                    phase("stop");insert(4);
                    await(()->pgCount("items")==2&&subscription(journal,"postgres").acknowledged>subscription(journal,"hive").acknowledged);
                    require(originalSequence==subscription(journal,"hive").acknowledged&&original.equals(nativeReceipt(publication)),
                            "Hive advanced its receipt during the outage");
                    phase("start");
                }
                await(()->hiveCount("items")==2&&subscription(journal,"hive").acknowledged==subscription(journal,"postgres").acknowledged);
                String caughtUp=nativeReceipt(publication);
                require(ownership.equals(verifyNativeReceipts(generation,original,caughtUp)),
                        "Hive catch-up replaced native batch history or ownership");
                if(CATALOG_FAILOVER)System.out.println("HIVE_POSTGRES_CATALOG_CDC_ACCEPTED");
                else if(HDFS_HA)System.out.println("HIVE_HDFS_HA_CDC_ACCEPTED");
                else if(SERVER2_REPLACEMENT)System.out.println("HIVE_SERVER2_REPLACEMENT_CDC_ACCEPTED");
                else System.out.println(METASTORE_FAILOVER?"HIVE_METASTORE_FAILOVER_ACCEPTED":"HIVE_PIPELINE_OUTAGE_RECOVERY_ACCEPTED");
                kill();insert(5);start();
                await(()->pgCount("items")==3&&hiveCount("items")==3
                        &&subscription(journal,"hive").acknowledged==subscription(journal,"postgres").acknowledged
                        &&!caughtUp.equals(nativeReceipt(publication)));
                require(generation.equals(journal.status().get("generation"))&&snapshot.equals(journal.snapshot("source",TableSchema.identity(id,"","items")).snapshotId),"Worker restart repeated/reset snapshot identity");
                String restarted=nativeReceipt(publication);
                require(ownership.equals(verifyNativeReceipts(generation,original,caughtUp,restarted)),
                        "Worker restart replaced native Hive batch history or ownership");
                System.out.println("HIVE_PIPELINE_WORKER_RESTART_ACCEPTED");
                pg("ALTER TABLE "+Sql.pg(id+"_pg")+".items ADD CONSTRAINT block_next CHECK(id<6)");insert(6);
                await(()->"PAUSED".equals(subscription(journal,"postgres").state)&&hiveCount("items")==4
                        &&subscription(journal,"hive").acknowledged>subscription(journal,"postgres").acknowledged);
                require(pgCount("items")==3,"Failed SQL transaction was committed");
                String siblingPaused=nativeReceipt(publication);
                long error=subscription(journal,"postgres").errorGeneration;
                pg("ALTER TABLE "+Sql.pg(id+"_pg")+".items DROP CONSTRAINT block_next");
                command("resume",configuration.toString(),"postgres",Long.toString(error));
                await(()->pgCount("items")==4&&subscription(journal,"postgres").acknowledged==subscription(journal,"hive").acknowledged);
                require(siblingPaused.equals(nativeReceipt(publication))
                        &&ownership.equals(verifyNativeReceipts(generation,original,caughtUp,restarted,siblingPaused)),
                        "SQL sibling retry changed Hive publication progress or native history");
                Map<String,String> receipts=new LinkedHashMap<>();
                receipts.put("nativeOwnerResourceAndLocationSha256",ownership);
                receipts.put("snapshotId",snapshot);
                receipts.put("original",original);
                receipts.put("after"+recoveryPhaseKey(),caughtUp);
                receipts.put("afterWorkerRestart",restarted);
                receipts.put("duringSqlSiblingPause",siblingPaused);
                new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(directory.resolve("receipts.json").toFile(),receipts);
                String recovery=CATALOG_FAILOVER?"PostgreSQL catalog promotion":HDFS_HA?"NameNode promotion":METASTORE_FAILOVER?"Metastore failover":SERVER2_REPLACEMENT?"HiveServer2 replacement":"Hive restart";
                System.out.println("HIVE_RECEIPTS_ACCEPTED: exact batches survive "+recovery+" and Worker restart under the original native owner, resource and warehouse location");
                PipelineConfig.Target target=config.targets.get(0);try(HiveSqlClient sql=new HiveSqlClient(target.url,target.username,target.password,300,4*1024*1024,16*1024*1024)){sql.execute("DROP VIEW "+analyticalTable("items"));}insert(7);await(()->pgCount("items")==5&&"PAUSED".equals(subscription(journal,"hive").state));require("HIVE_TABLE_MISSING_REBUILD_REQUIRED".equals(subscription(journal,"hive").errorCode),"Missing view did not isolate its target");Map<String,Object> paused=PipelineControls.pause(config);Map<?,?> fences=(Map<?,?>)paused.get("targetFences");require("FENCED".equals(fences.get("postgres"))&&String.valueOf(fences.get("hive")).startsWith("UNCONFIRMED"),"Pause overstated the materialized fence");
            }
            String recovery=CATALOG_FAILOVER?"PostgreSQL catalog promotion within the original Metastore":HDFS_HA?"NameNode promotion within the original HiveServer2":METASTORE_FAILOVER?"Metastore failover within the original HiveServer2":
                    SERVER2_REPLACEMENT?"HiveServer2 replacement with independent SQL progress and catch-up":
                    "Hive outage with independent SQL progress and catch-up";
            System.out.println("HIVE_PIPELINE_ACCEPTED: actual MySQL8.4 to PostgreSQL17+Hive4.0.1, "
                    +"snapshot/CDC/uint64/decimal/JSON/binary/generated/keyless, "+recovery
                    +", Worker SIGKILL resume, SQL error repair/retry while Hive continues, missing-view isolation and pause fences");
        }finally{kill();source("DROP DATABASE IF EXISTS "+Sql.quoteCatalogIdentifier("MYSQL", id));}
    }
    static String recoveryPhaseKey(){
        if(CATALOG_FAILOVER)return "CatalogPromotion";
        if(HDFS_HA)return "NameNodePromotion";
        if(SERVER2_REPLACEMENT)return "Server2Replacement";
        return METASTORE_FAILOVER?"MetastoreFailover":"TargetRestart";
    }
    public static void main(String[] args)throws Exception{
        if(args.length==1&&"reject-untrusted".equals(args[0])){
            rejectedCertificate("hive");
            System.out.println("HIVE_TLS_UNTRUSTED_CA_REJECTED");
        }else new HivePipelineAcceptance().run();
    }
}
