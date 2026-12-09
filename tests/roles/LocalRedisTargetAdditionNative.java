package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.platform.ConsoleServer;
import io.github.rivomesh.platform.PlatformConfig;
import io.github.rivomesh.platform.TaskService;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Local durable H2 and actual Redis. Synthetic captured transactions exercise the real fanout and publisher. */
public final class LocalRedisTargetAdditionNative {
    private static final String SOURCE = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String GENERATION = "native-local-redis-generation";
    private static final String ADMIN = "local-redis-fixture-admin";

    public static void main(String[] arguments) throws Exception{
        System.setProperty("h2.bindAddress","127.0.0.1");
        var root=Path.of(arguments[0]).toRealPath();
        var mode=arguments[1];
        if("seed-original".equals(mode)){
            seedOriginal(load(root,"before"),load(root,"after"),table(),false);
            return;
        }
        if("pre-commit-crash".equals(mode)){
            var before=load(root,"before");
            var after=load(root,"after");
            var preview=OfflineTargetAddition.approvalPreview(before,after);
            require(preview.cutSha256()!=null,"A locked cut must first have approval");
            var checkpoints=new AtomicInteger();
            OfflineTargetAddition.applyReviewed(before,after,preview.cutSha256(),
                    ()->{if(checkpoints.incrementAndGet()==2)Runtime.getRuntime().halt(76);},()->{});
            throw new AssertionError("Precommit failpoint did not run");
        }
        if("console-crash".equals(mode)){
            crashConsole(root);
            throw new AssertionError("Postcommit failpoint did not run");
        }
        if("broker-anchor-crash".equals(mode)){
            crashAfterBrokerAnchor(root);
            throw new AssertionError("Broker failpoint did not run");
        }
        int port=Integer.parseInt(mode);
        var details=new LinkedHashMap<String,Object>();
        details.put("cli",exercise(Files.createDirectory(root.resolve("cli")),port,"cli"));
        details.put("console",exercise(Files.createDirectory(root.resolve("console")),port,"console"));
        details.put("lostReceipt",exercise(Files.createDirectory(root.resolve("receipt")),port,"lost-receipt"));
        System.out.println(Codec.encode(details));
    }

    private static void seedOriginal(PipelineConfig before,PipelineConfig after,TableSchema table, boolean reviewActiveWriter)throws Exception{
        var original=before.targets.getFirst();
        try(var journal=new JdbcJournal(before.journalSettings())){
            journal.initialize(before.fingerprint(),GENERATION,before.subscribers());
            var lease=journal.claim("before",30000,before.fingerprint());
            journal.saveSchema(lease,table);
            journal.baseline(lease,position(1));
            var snapshot=journal.beginSnapshot(lease,"source",table,position(1));
            journal.appendSnapshot(lease,snapshot,0,List.of(List.of(Cell.value("1"))));
            journal.finishSnapshot(lease,snapshot);
            snapshot=journal.snapshot("source",table.id);
            while(!journal.seedIdentities(lease,table,snapshot)){}
            require(journal.append(lease,transaction(table,2))==1,"Retained transaction follows a complete snapshot");
            if(reviewActiveWriter)
                require("TARGET_ADDITION_STOP_WORKER_REQUIRED".equals(OfflineTargetAddition.review(before,after).code()),
                        "Active H2 writer prevents a review");
            try(var sink=open(before,original,journal,lease)){
                SnapshotDispatcher.prepare(journal,lease,sink,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                require(drain(journal,lease,table,snapshot,List.of(sink))==1,"Original Redis advances to the cut");
            }
            require(journal.collect(lease,10)==1,"Journal reclaims original transaction payload");
            journal.release(lease);
        }
    }

    private static Map<String,Object> exercise(Path root,int redisPort,String operation)throws Exception{
        var before=definition(root,redisPort,List.of("original"));
        var after=definition(root,redisPort,List.of("original","newstream"));
        write(root,"before",before);
        write(root,"after",after);
        var original=before.targets.getFirst();
        var added=after.targets.getLast();
        var table=table();
        String baseline=System.getenv("TARGET_ADDITION_REDIS_BASELINE");
        if(baseline==null)seedOriginal(before,after,table,true);
        else{
            String classes=Path.of(LocalRedisTargetAdditionNative.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            processWithClasspath(classes+java.io.File.pathSeparator+baseline,LocalRedisTargetAdditionNative.class.getName(),
                    root,0,root.toString(),"seed-original");
        }
        String snapshotId;
        try(var journal=new JdbcJournal(before.existingJournalSettings())){
            snapshotId=journal.snapshot("source",table.id).snapshotId;
        }
        var oldEvents=events(original);
        require(oldEvents.stream().map(e->e.kind).toList().equals(List.of(
                "SCHEMA","SNAPSHOT_BEGIN","SNAPSHOT_ROW","SNAPSHOT_END","BEGIN","ROW","COMMIT")),
                "Native original stream contains the original snapshot and its exact commit");
        var oldIdentity=storedReceipt(before,original.id);
        require(!oldIdentity.isEmpty(),"Original H2 native receipt is persisted");
        requireApproved(before,after);
        if("lost-receipt".equals(operation)){
            try(var redis=redis(original)){
                var last=redis.xinfoStream(original.messaging.stream).getLastEntry();
                require(redis.xdel(original.messaging.stream,last.getID())==1,"Lost actual old Redis COMMIT entry");
            }
            require("TARGET_ADDITION_LOCAL_REDIS_RECEIPT_CHANGED".equals(OfflineTargetAddition.review(before,after).code())
                            &&before.fingerprint().equals(fingerprint(before))&&oldIdentity.equals(storedReceipt(before,original.id))
                            &&additionRows(before,added.id)==0,
                    "Review refuses lost native COMMIT without changing old H2 identity or receipts");
            return Map.of("missingNativeCommitRejected",true,"originalMetadataPreserved",true);
        }
        try(var redis=redis(added)){
            redis.xadd(added.messaging.stream,StreamEntryID.NEW_ENTRY,Map.of("external","data"));
            require("TARGET_ADDITION_LOCAL_REDIS_DESTINATION_OCCUPIED".equals(OfflineTargetAddition.review(before,after).code()),
                    "A created native Redis key blocks review without any H2 mutation");
            redis.del(added.messaging.stream);
        }
        if("console".equals(operation)){
            child(root,"console-crash",77);
            require(before.targets.size()==1&&after.fingerprint().equals(fingerprint(after)),
                    "Committed H2 configuration survived a process halt before console publication");
            finishConsole(root);
        }else{
            verifyReplacedFile(before,after);
            child(root,"pre-commit-crash",76);
            require(before.fingerprint().equals(fingerprint(before))&&additionRows(before,added.id)==0,
                    "Precommit process halt rolled back the H2 job, introduction and publication DML");
            var review=Codec.JSON.readTree(cli(root,0,"review-add-target",root.resolve("before.yml").toString(),root.resolve("after.yml").toString()));
            require("READY".equals(review.path("status").asText()),"Public review CLI validates the same native cut");
            requireApplyCli(root,"TARGET_ADDITION_APPLIED");
            requireApplyCli(root,"TARGET_ADDITION_ALREADY_APPLIED");
        }
        require(oldIdentity.equals(storedReceipt(after,original.id))&&oldEvents.stream().map(e->e.id).toList()
                .equals(events(original).stream().map(e->e.id).toList()),"Physical original receipt and Redis entries were unchanged by the append");
        require(additionRows(after,added.id)==3,"One durable introduction, subscriber and publication cursor belong to the appended target");
        try(var redis=redis(added)){
            require(!redis.exists(added.messaging.stream),"H2 commit itself never creates the new Redis Stream");
            redis.xadd(added.messaging.stream,StreamEntryID.NEW_ENTRY,Map.of("external","after-h2-commit"));
        }
        try(var journal=new JdbcJournal(after.existingJournalSettings())){
            journal.verifyIdentity(after.fingerprint(),after.subscribers());
            require(journal.snapshot("source",table.id).snapshotId.equals(snapshotId),"Exact original source snapshot retained");
            var lease=journal.claim("first-start-collision",30000,after.fingerprint());
            try(var sink=open(after,added,journal,lease)){
                try{
                    prepareCdc(lease,table,sink);
                    throw new AssertionError("Native pre-existing history was adopted");
                }catch(IllegalStateException refused){
                    require("PUBLICATION_REDIS_INTRODUCTION_CONFLICT".equals(refused.getMessage()),"Expected native vacancy guard");
                }
            }finally{journal.release(lease);}
        }
        try(var redis=redis(added)){
            require(redis.xlen(added.messaging.stream)==1&&redis.hget(RedisMessagePublisher.OWNERS,added.messaging.stream)==null,
                    "Foreign Redis stream remains untouched without claiming its owner field");
            redis.del(added.messaging.stream);
        }
        if("cli".equals(operation)){
            child(root,"broker-anchor-crash",78);
            require(storedReceipt(after,added.id).isEmpty(),"Actual broker anchor is confirmed before any H2 transport receipt");
            require(events(added).stream().map(event->event.kind).toList().equals(List.of("PUBLICATION_START")),
                    "The transaction wrote only the retained physical marker");
            restartRedis(root.getParent());
            require(events(added).stream().map(event->event.kind).toList().equals(List.of("PUBLICATION_START")),
                    "Only the exact retained marker survives Redis restart on the original AOF");
            Thread.sleep(700);
        }
        appendAndDrain(after,table,3);
        appendAndDrain(after,table,4);
        var newEvents=events(added);
        require(newEvents.stream().map(e->e.kind).toList().equals(List.of("PUBLICATION_START","SCHEMA","BEGIN","ROW","COMMIT","BEGIN","ROW","COMMIT"))
                &&newEvents.getFirst().sequence==1&&newEvents.get(4).sequence==2&&newEvents.getLast().sequence==3
                &&position(4).equals(newEvents.getLast().position),
                "New Redis received schema and only the suffix after cut 1, including after repeated journal/Worker reopen");
        var oldAfter=events(original);
        require(oldAfter.size()==oldEvents.size()+6&&oldAfter.getLast().sequence==3,"Original Redis target independently advances to 3");
        var report=new LinkedHashMap<String,Object>(Map.of("startSequence",1,"finalSequence",3,"suffixEvents",newEvents.size()-1,
                "publicationStartMarkers",1,"originalReceiptPreserved",true,"preexistingNativeStreamRejected",true,
                "hardHaltRecovered",true,"snapshotId",snapshotId));
        if("cli".equals(operation)){
            report.put("samePathFileReplacementRejected",true);
            report.put("nativeAnchorHaltAndBrokerRestartRecovered",true);
        }else if(browserEnabled()){
            report.put("browserApproval",Codec.JSON.readTree(Files.readString(root.resolve("browser-approval.json"))));
            report.put("browserReceipt",Codec.JSON.readTree(Files.readString(root.resolve("browser-receipt.json"))));
        }
        return report;
    }

    private static void crashAfterBrokerAnchor(Path root)throws Exception{
        var after=load(root,"after");
        var target=after.targets.getLast();
        try(var journal=new JdbcJournal(after.existingJournalSettings())){
            var lease=journal.claim("only-native-anchor",1200,after.fingerprint());
            try(var sink=open(after,target,journal,lease)){
                var start=sink.activate(lease.epoch);
                require(start.sequence==1,"Exact H2 offline append sequence before first publication");
                try(var publisher=(ConfirmedPublisher.RetainedCut) MessagePublishers.open(target,MessagePublishers.binding(after.pipelineId,target.id,GENERATION))){
                    publisher.prepareLocalIntroduction(false,MessageSink.retainedCutMarker(publisher.introductionEventKey(),after.pipelineId,GENERATION,target.id,
                            target.mappings.get("origin"),start.sequence,lease.epoch));
                    require(publisher.confirmedProgress().startsWith("REDIS_V1:1-0:"),"Native AOF confirmed the real marker");
                    // Simulate loss immediately after the actual publisher returns, before H2 records transport identity or progress.
                    Runtime.getRuntime().halt(78);
                }
            }
        }
    }

    private static void restartRedis(Path root)throws Exception{
        Files.writeString(root.resolve("redis-restart-request"),"restart");
        long expires=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
        while(!Files.isRegularFile(root.resolve("redis-restart-complete"))&&System.nanoTime()<expires)Thread.sleep(40);
        require(Files.isRegularFile(root.resolve("redis-restart-complete")),"Native Redis restarted using its original AOF files");
    }

    private static void verifyReplacedFile(PipelineConfig before,PipelineConfig after)throws Exception{
        var approval=OfflineTargetAddition.approvalPreview(before,after).cutSha256();
        var file=before.localDirectory().resolve("rivomesh.mv.db");
        var copy=file.resolveSibling("same-bytes-copy.mv.db");
        var original=file.resolveSibling("original-fenced.mv.db");
        Files.copy(file,copy);
        Files.move(file,original);
        try{
            Files.move(copy,file);
            try{
                OfflineTargetAddition.applyReviewed(before,after,approval,()->{},()->{});
                throw new AssertionError("Review authorized a replaced H2 file");
            }catch(IllegalStateException changed){
                require("TARGET_ADDITION_PREVIEW_STALE".equals(changed.getMessage()),"The inode is part of the approved cut");
            }
            require(before.fingerprint().equals(fingerprint(before))&&additionRows(before,after.targets.getLast().id)==0,
                    "Identical replacement bytes are preserved and no cursor is created");
        }finally{
            Files.deleteIfExists(file);
            Files.move(original,file);
            Files.deleteIfExists(copy);
        }
    }

    private static void requireApproved(PipelineConfig before,PipelineConfig after){
        var preview=OfflineTargetAddition.approvalPreview(before,after);
        require(preview.cutSha256()!=null&&preview.review().observedStartSequence()==1,
                "Read-only H2/Redis preview reports the exact cut, got "+preview.review());
    }

    private static void appendAndDrain(PipelineConfig config,TableSchema table,int ordinal)throws Exception{
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            var lease=journal.claim("after-"+ordinal,30000,config.fingerprint());
            try(var old=open(config,config.targets.getFirst(),journal,lease);
                var added=open(config,config.targets.getLast(),journal,lease)){
                var snapshot=journal.snapshot("source",table.id);
                require(position(2).equals(journal.subscriptionStarts(lease,position(ordinal-1)).get(added.id())),
                        "Resume preserves the initial durable MySQL position for the new stream");
                journal.append(lease,transaction(table,ordinal));
                SnapshotDispatcher.prepare(journal,lease,old,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                prepareCdc(lease,table,added);
                require(drain(journal,lease,table,snapshot,List.of(old,added))==2
                                &&old.checkpoint().sequence==ordinal-1&&added.checkpoint().sequence==ordinal-1,
                        "Both real Redis targets confirm the same retained source transaction");
            }finally{journal.release(lease);}
        }
    }

    private static void crashConsole(Path root)throws Exception{
        var before=load(root,"before");
        var after=load(root,"after");
        Files.createDirectories(root.resolve("tasks"));
        Files.copy(root.resolve("before.yml"),root.resolve("tasks/fixture.yml"));
        var platform=platform(root);
        try(var client=HttpClient.newHttpClient();var tasks=new TaskService(platform);var server=new ConsoleServer(platform,tasks)){
            server.start();
            String base="http://127.0.0.1:"+server.port()+"/api/tasks/"+before.pipelineId;
            String route=base+"/configuration";
            var current=http(client,route,"GET",null,null,200);
            var editable=((ObjectNode)current.path("config")).deepCopy();
            ((ArrayNode)editable.path("targets")).add(Codec.JSON.valueToTree(after.targets.getLast()));
            var request=new LinkedHashMap<String,Object>(Map.of("config",editable,"expectedRevision",current.path("revision").asText()));
            var approval=http(client,route+"/validate","POST",request,null,200).path("targetAdditionReview");
            require("READY".equals(approval.path("status").asText())&&approval.path("approval").isTextual(),"Standalone console minted a native H2 cut approval, got "+approval);
            request.put("approval",approval.path("approval").asText());
            request.put("confirmOffline",true);
            JsonNode replayBody=Codec.JSON.valueToTree(request);
            var registry=root.resolve("console-data/controller.json");
            try(var lock=connect(before);var row=lock.createStatement()){
                lock.setAutoCommit(false);
                try(var held=row.executeQuery("SELECT epoch FROM \"sync_log\".\"rm_job\" FOR UPDATE")){
                    require(held.next(),"Held actual H2 job writer fence for staging");
                }
                String requestId="local_redis_append";
                JsonNode accepted;
                if(browserEnabled()){
                    var result=browser(root,server,"addition-approve",before.pipelineId,"target",after.targets.getLast());
                    var submitted=result.remove("submission");
                    require(submitted.path("body").path("expectedRevision").equals(current.path("revision"))
                                    &&submitted.path("body").path("config").equals(editable),
                            "Chrome submitted the exact saved revision and approved target");
                    requestId=submitted.path("requestId").asText();
                    replayBody=submitted.path("body");
                    accepted=http(client,base,"GET",null,null,200);
                    Files.writeString(root.resolve("browser-approval.json"),Codec.encode(result));
                }else{
                    accepted=http(client,route+"/target-addition","POST",request,requestId,202);
                }
                require("PENDING".equals(accepted.path("operations").get(0).path("status").asText()),"Console staged its immutable operation before release");
                Files.writeString(root.resolve("request.json"),replayBody.toString());
                Files.writeString(root.resolve("request-id"),requestId);
                Files.move(registry,root.resolve("pending-controller.json"));
                Files.createDirectory(registry);
                lock.rollback();
                long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
                while(!after.fingerprint().equals(fingerprint(after))&&System.nanoTime()<deadline)Thread.sleep(40);
                require(after.fingerprint().equals(fingerprint(after))&&http(client,route,"GET",null,null,200)
                        .path("config").path("targets").size()==1,"Actual H2 commit is visible while console publication is unavailable");
                Runtime.getRuntime().halt(77);
            }
        }
    }

    private static void finishConsole(Path root)throws Exception{
        var after=load(root,"after");
        var registry=root.resolve("console-data/controller.json");
        Files.delete(registry);
        Files.move(root.resolve("pending-controller.json"),registry);
        var platform=platform(root);
        try(var client=HttpClient.newHttpClient();var tasks=new TaskService(platform);var server=new ConsoleServer(platform,tasks)){
            server.start();
            String base="http://127.0.0.1:"+server.port()+"/api/tasks/"+after.pipelineId;
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
            JsonNode task,operation;
            do{
                task=http(client,base,"GET",null,null,200);
                operation=task.path("operations").get(0);
                if("SUCCEEDED".equals(operation.path("status").asText()))break;
                Thread.sleep(40);
            }while(System.nanoTime()<deadline);
            require("TARGET_ADDITION_ALREADY_APPLIED".equals(operation.path("code").asText())
                    &&"1".equals(operation.path("result").path("startSequence").asText())
                    &&"STOPPED".equals(task.path("desired").asText()),"Console reran the existing operation after restart");
            var config=http(client,base+"/configuration","GET",null,null,200);
            require(config.path("config").path("targets").size()==2,"Committed candidate became visible after restart");
            var replay=http(client,base+"/configuration/target-addition","POST",Codec.JSON.readTree(Files.readString(root.resolve("request.json"))),
                    Files.readString(root.resolve("request-id")),202);
            require(replay.path("operations").size()==1,"Same request does not stage a duplicate");
            if(browserEnabled()){
                var result=browser(root,server,"addition-receipt",after.pipelineId,"targetId",after.targets.getLast().id);
                Files.writeString(root.resolve("browser-receipt.json"),Codec.encode(result));
            }
        }
    }

    private static boolean browserEnabled(){return System.getenv("TARGET_ADDITION_CHROME")!=null;}

    private static ObjectNode browser(Path root,ConsoleServer server,String stage,String task,String field,Object value)throws Exception{
        var output=root.resolve("browser-output.json");
        var error=root.resolve("browser-error.log");
        var process=new ProcessBuilder("node",System.getenv("TARGET_ADDITION_CHROME_SCRIPT"),System.getenv("TARGET_ADDITION_CHROME"),stage)
                .redirectOutput(output.toFile()).redirectError(error.toFile()).start();
        try{
            try(var input=process.getOutputStream()){
                input.write(Codec.encode(Map.of("address","http://127.0.0.1:"+server.port(),
                        "taskId",task,"admin",ADMIN,field,value)).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            require(process.waitFor(45,TimeUnit.SECONDS),"Timed out in native Chrome "+stage);
            require(process.exitValue()==0,"Chrome "+stage+" failed: "+Files.readString(error));
            return (ObjectNode)Codec.JSON.readTree(Files.readString(output));
        }finally{
            if(process.isAlive())process.destroyForcibly().waitFor(8,TimeUnit.SECONDS);
            Files.deleteIfExists(output);
        }
    }

    private static PlatformConfig platform(Path root) {
        var platform=new PlatformConfig();
        platform.port=0;
        platform.pollMillis=100;
        platform.tasksDirectory=root.resolve("tasks").toString();
        platform.dataDirectory=root.resolve("console-data").toString();
        platform.authToken=ADMIN;
        platform.sessions.secureCookie=false;
        return platform;
    }

    private static JsonNode http(HttpClient client,String url,String method,Object body,String request,int status)throws Exception{
        var input=HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).header("Authorization","Bearer "+ADMIN);
        if(request!=null)input.header("X-Request-Id",request);
        if(body!=null)input.header("Content-Type","application/json");
        var response=client.send(input.method(method,body==null?HttpRequest.BodyPublishers.noBody():
                HttpRequest.BodyPublishers.ofString(Codec.encode(body))).build(),HttpResponse.BodyHandlers.ofString());
        require(response.statusCode()==status,"Unexpected HTTP "+method+" result "+response.statusCode()+": "+response.body());
        return Codec.JSON.readTree(response.body());
    }

    private static void requireApplyCli(Path root,String code)throws Exception{
        var output=Codec.JSON.readTree(cli(root,0,"add-target",root.resolve("before.yml").toString(),root.resolve("after.yml").toString(),"--confirm-offline"));
        require(code.equals(output.path("code").asText())&&output.path("startSequence").asLong()==1,"Public CLI preserved exact cut: "+output);
    }

    private static void child(Path root,String mode,int expected)throws Exception{
        process(LocalRedisTargetAdditionNative.class.getName(),root,expected,root.toString(),mode);
    }

    private static String cli(Path root,int exit,String... arguments)throws Exception{
        return process("io.github.rivomesh.Main",root,exit,arguments);
    }

    private static String process(String main,Path root,int expected,String... arguments)throws Exception{
        return processWithClasspath(System.getProperty("java.class.path"),main,root,expected,arguments);
    }

    private static String processWithClasspath(String classpath,String main,Path root,int expected,String... arguments)throws Exception{
        var command=new java.util.ArrayList<>(List.of(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx256m","-XX:ActiveProcessorCount=2","-Dh2.bindAddress=127.0.0.1","-cp",classpath,main));
        command.addAll(List.of(arguments));
        var log=root.resolve("last-child.log");
        var process=new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try{
            require(process.waitFor(browserEnabled()?60:30,TimeUnit.SECONDS),"Timed out in isolated child JVM");
            String text=Files.readString(log);
            require(process.exitValue()==expected,"Child JVM "+main+" exited "+process.exitValue()+": "+text);
            return text;
        }finally{
            if(process.isAlive())process.destroyForcibly().waitFor(8,TimeUnit.SECONDS);
        }
    }

    private static PipelineConfig definition(Path root,int port,List<String> ids)throws Exception{
        var config=new PipelineConfig();
        config.pipelineId="local-redis-"+root.getFileName();
        config.source.username="fixture-reader";
        config.source.clusterId="fixture-source";
        config.databases.add("origin");
        config.journal.path=root.resolve("console-data/journals").resolve(config.pipelineId).toString();
        for(String id:ids){
            var target=new PipelineConfig.Target();
            target.id=id;
            target.setProductId("REDIS_STREAMS");
            target.url="redis://"+("original".equals(id)?"127.0.0.1":"localhost")+":"+port+"/0";
            target.password=System.getenv("TARGET_ADDITION_REDIS_PASSWORD");
            target.messaging=new PipelineConfig.Messaging();
            target.messaging.stream=config.pipelineId+"-"+id;
            target.syncMode="original".equals(id)?PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL:PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            target.mappings.put("origin","original".equals(id)?"history":"suffix");
            config.targets.add(target);
        }
        config.validate();
        config.prepareLocalDirectory();
        return config;
    }

    private static PipelineConfig load(Path root,String name)throws Exception{return PipelineConfig.load(root.resolve(name+".yml"));}
    private static void write(Path root,String name,PipelineConfig config)throws Exception{Files.writeString(root.resolve(name+".yml"),Codec.encode(config));}
    private static Connection connect(PipelineConfig config)throws Exception{
        var settings=config.existingJournalSettings();
        return JdbcConnections.open(settings.driver,settings.url,settings.username,settings.password);
    }

    private static String fingerprint(PipelineConfig config)throws Exception{
        try(var connection=connect(config);var statement=connection.createStatement();
            var rows=statement.executeQuery("SELECT fingerprint FROM \"sync_log\".\"rm_job\"")){
            require(rows.next(),"H2 flow exists");
            return rows.getString(1);
        }
    }

    private static String storedReceipt(PipelineConfig config,String id)throws Exception{
        try(var connection=connect(config);var query=connection.prepareStatement("""
                SELECT p.stream_seq,p.transaction_hash,t.payload FROM "sync_log"."rm_publication" p
                JOIN "sync_log"."rm_publication_transport" t ON p.pipeline_id=t.pipeline_id AND p.subscription_id=t.subscription_id
                WHERE p.subscription_id=?
                """)){
            query.setString(1,id);
            try(var rows=query.executeQuery()){return rows.next()?rows.getLong(1)+":"+rows.getString(2)+":"+rows.getString(3):"";}
        }
    }

    private static int additionRows(PipelineConfig config,String id)throws Exception{
        try(var connection=connect(config)){
            int count=0;
            for(String table:List.of("subscription","subscription_start","publication")){
                try(var query=connection.prepareStatement("SELECT COUNT(*) FROM \"sync_log\".\"rm_"+table+"\" WHERE subscription_id=?")){
                    query.setString(1,id);
                    try(var rows=query.executeQuery()){
                        require(rows.next(),"H2 addition metadata is readable");
                        count+=rows.getInt(1);
                    }
                }
            }
            return count;
        }
    }

    private static Jedis redis(PipelineConfig.Target target){
        var endpoint=URI.create(target.url);
        var broker=new Jedis(endpoint.getHost(),endpoint.getPort());
        broker.auth(target.password);
        return broker;
    }

    private static List<MessageEvent> events(PipelineConfig.Target target)throws Exception{
        try(var client=redis(target)){
            return client.xrange(target.messaging.stream,StreamEntryID.MINIMUM_ID,StreamEntryID.MAXIMUM_ID).stream()
                    .map(entry->Codec.decode(entry.getFields().get("body"),MessageEvent.class)).toList();
        }
    }

    private static SinkAdapter open(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,Journal.Lease lease)throws Exception{
        var sub=journal.subscriptions().stream().filter(item->target.id.equals(item.id)).findFirst().orElseThrow();
        return PipelineSinks.open(config,target,GENERATION,journal,lease,sub.acknowledged);
    }

    private static void prepareCdc(Journal.Lease lease,TableSchema table,SinkAdapter sink)throws Exception{
        SnapshotDispatcher.prepareForChanges(lease,sink,List.of(table),()->{},new SubscriberFailure());
    }

    private static int drain(JdbcJournal journal,Journal.Lease lease,TableSchema table,Journal.SnapshotState snapshot,List<SinkAdapter> sinks)throws Exception{
        return new FanoutDispatcher(journal,lease,sinks,Map.of(table.id,table),
                record->journal.normalize(lease,record,Map.of(table.id,table),Map.of(table.id,snapshot.baseline),
                        (baseline,id)->MysqlCdcSource.coversRetainedPosition(baseline,position(Integer.parseInt(id.split(":")[1])))))
                .drain(10);
    }

    private static TableSchema table(){
        var table=new TableSchema();
        table.database="origin";
        table.name="items";
        table.id=TableSchema.identity(table.database,"",table.name);
        table.primaryKey.add("id");
        var column=new TableSchema.Column();
        column.name="id";
        column.type=TableSchema.Type.INT64;
        column.nullable=false;
        table.columns.add(column);
        return table;
    }

    private static SourcePosition position(int ordinal){
        return new SourcePosition(1,"MYSQL","fixture-source",Map.of("gtidSet",SOURCE+(ordinal==1?":1":":1-"+ordinal),
                "file","bin.000001","offset",Integer.toString(ordinal),"serverUuid",SOURCE));
    }

    private static SourceTransaction transaction(TableSchema table,int ordinal){
        var transaction=new SourceTransaction();
        transaction.id=SOURCE+":"+ordinal;
        transaction.streamGeneration=GENERATION;
        transaction.position=position(ordinal);
        var change=new Change();
        change.eventId=transaction.id+":0";
        change.tableId=table.id;
        change.operation=Change.Operation.INSERT;
        change.after=List.of(Cell.value(Integer.toString(ordinal)));
        transaction.changes.add(change);
        return transaction;
    }

    private static void require(boolean condition,String message){if(!condition)throw new AssertionError(message);}
}
