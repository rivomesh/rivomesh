package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.recovery.FailureEvidence;
import io.github.rivomesh.recovery.FailureEvidenceCapture;
import io.github.rivomesh.recovery.FailureEvidenceStore;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.RestoreParams;
import redis.clients.jedis.params.XReadGroupParams;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** The release materializer and journal against a native vendor, with deterministic source events. */
public final class MaterializedRecoveryAcceptance {
    private static final String DATABASE = "sales", DESTINATION = "analytics", PEER = "peer";
    private static final int MESSAGE_BYTES = 8192;

    public static void main(String[] args) throws Exception {
        String product = args[0];
        if(args.length==2&&!args[1].isEmpty()){
            for(String count:args[1].split(",")) measureCapacity(args[0],Integer.parseInt(count));
            return;
        }
        PipelineConfig config = configuration(args[0]);
        waitForDoris(config);
        TableSchema table = table();
        String generation = UUID.randomUUID().toString();

        try (var journal = new JdbcJournal(config.journalSettings())) {
            journal.initialize(config.fingerprint(), generation, config.subscribers());
            var lease = journal.claim("fixture-source", 600_000);
            var target = config.targets.getFirst();
            var publication = new JdbcPublicationStore(journal, DESTINATION, lease);
            String snapshotReceipt;
            try (var sink = PipelineSinks.open(config, target, generation, journal, lease, 0)) {
                sink.activate(lease.epoch);
                journal.saveSchema(lease, table);
                var snapshot = journal.beginSnapshot(lease, "source", table, position(0));
                journal.finishSnapshot(lease, snapshot);
                sink.prepare(lease.epoch, table);
                sink.beginSnapshot(lease.epoch, table, snapshot);
                sink.finishSnapshot(lease.epoch, table, snapshot);
                snapshotReceipt = publication.progress();
                require(snapshotReceipt != null, "The native snapshot has no receipt");

                SourceTransaction first = append(journal, lease, table, generation, 1, "native predecessor");
                sink.apply(lease.epoch, 1, first);
                journal.acknowledge(lease, DESTINATION, 1);
                journal.acknowledge(lease, PEER, 1);
                SourceTransaction failed = append(journal, lease, table, generation, 2, "x".repeat(16_000));
                try {
                    sink.apply(lease.epoch, 2, failed);
                    throw new AssertionError("Expected to refuse an oversized message before native mutation");
                } catch (IllegalStateException error) {
                    require("MESSAGE_TOO_LARGE".equals(error.getMessage()), "Unexpected native failure");
                }
                var evidence = new SubscriberFailure();
                evidence.phase = SubscriberFailure.Phase.TARGET_APPLY;
                evidence.sequence = 2;
                evidence.transactionId = failed.id;
                evidence.projectedHash = Codec.sha256(Codec.encode(failed));
                journal.pauseFailure(lease, DESTINATION, "MESSAGE_TOO_LARGE", evidence);
                journal.acknowledge(lease, PEER, 2);
            }
            if("RABBITMQ".equals(product)) drainRabbitBusiness(target);
            var pause=journal.pausePipeline();
            long reviewEpoch=pause.epoch;

            var paused = new JdbcPublicationStore(journal, DESTINATION, null);
            paused.activate(reviewEpoch);
            var before = journal.inspectFailure(DESTINATION, 1, 100_000);
            String confirmed = paused.progress();
            require(!snapshotReceipt.equals(confirmed), "Incremental commit reused the snapshot receipt");
            Map<String, Object> result = DestinationReceiptReview.inspect(config, DESTINATION, 1);
            require("PRECEDING_RECEIPT_VERIFIED".equals(result.get("status"))
                    && target.productId().equals(result.get("product"))
                    && "1".equals(result.get("acknowledgedSequence")) && "2".equals(result.get("failedSequence"))
                    && Codec.sha256(confirmed).equals(result.get("nativeReceiptSha256")), "Wrong native predecessor evidence");
            assertUnchanged(journal, before, paused, confirmed);
            System.out.println("PASS " + product + " verifies the exact native receipt on its original resource.");

            // Deliberately replace the fixture's transport pointer with another real batch from the same target.
            paused.progress(reviewEpoch, confirmed, snapshotReceipt);
            try {
                DestinationReceiptReview.inspect(config, DESTINATION, 1);
                throw new AssertionError("A receipt from a different batch was accepted");
            } catch (IllegalStateException | io.github.rivomesh.SyncFailure error) {
                String code=error instanceof io.github.rivomesh.SyncFailure refused?refused.code:error.getMessage();
                String name=switch(product){
                    case "ACTIVEMQ_ARTEMIS"->"ARTEMIS";
                    case "ACTIVEMQ_CLASSIC"->"CLASSIC";
                    case "RABBITMQ"->"RABBIT";
                    default->target.productId();
                };
                require((name+"_RECOVERY_PUBLICATION_UNCERTAIN").equals(code),"Wrong refusal");
            } finally {
                paused.progress(reviewEpoch, snapshotReceipt, confirmed);
            }
            assertUnchanged(journal, before, paused, confirmed);
            System.out.println("PASS " + product + " refuses a different native batch and preserves source and peer ACKs.");
            if(target.product.materialized()){
                verifyMissingAnalyticalReceipt(config,target,journal,before,paused,confirmed,generation,table);
            }
            if(DestinationGapNotice.supports(target)){
                verifyGapNotice(config,target,journal,before,paused,confirmed);
            }
            if(target.messaging!=null&&target.messaging.retainPublicationAttempts
                    &&"1".equals(System.getenv("RIVOMESH_FIXTURE_SKIP"))){
                verifyBusinessSkip(config,target,journal,before,paused,confirmed,generation,table,pause);
                return;
            }
            if(target.messaging!=null&&target.messaging.retainPublicationAttempts){
                require("REJECTED_BEFORE_SEND".equals(result.get("deliveryAttempt")),
                        "Expected a durable preflight rejection before any broker call");
                paused.recordAttempt(reviewEpoch,2,before.failure.projectedHash,JdbcPublicationAttempt.State.SEND_ATTEMPTED);
                paused.recordAttempt(reviewEpoch,2,before.failure.projectedHash,JdbcPublicationAttempt.State.REJECTED_BEFORE_SEND);
                require("SEND_ATTEMPTED".equals(DestinationReceiptReview.inspect(config,DESTINATION,1).get("deliveryAttempt")),
                        "A later preflight failure overwrote a previous uncertain send");
                assertUnchanged(journal,before,paused,confirmed);
                System.out.println("PASS "+product+" retains preflight and uncertain send evidence without changing either ACK.");
            }
            if("RABBITMQ".equals(product)){
                refuseMissingRabbitPredecessor(config,target,generation,confirmed);
                assertUnchanged(journal,before,paused,confirmed);
            }
        }
    }

    private static void verifyBusinessSkip(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                           Journal.FailureReview before,JdbcPublicationStore publication,String confirmed,
                                           String generation,TableSchema table,Journal.PipelineState pause)throws Exception{
        var scope=new FailureEvidence.Scope();
        scope.taskId=config.pipelineId;
        scope.ownerNodeId="fixture-owner";
        scope.ownerDirectoryId=UUID.randomUUID().toString();
        var directory=Files.createTempDirectory("rivomesh-skip-evidence");
        var store=new FailureEvidenceStore(directory,scope,new FailureEvidenceStore.Limits());
        String id=UUID.randomUUID().toString();
        var evidence=FailureEvidenceCapture.capture(journal,store,scope,id,UUID.randomUUID().toString(),
                "fixture-revision","fixture-operator",target.id,1,100_000);
        var observation=FailureCheckpointInspection.inspect(config,store,id);
        require(observation.verdict==FailureCheckpointInspection.Verdict.CHECKPOINT_NOT_ADVANCED
                &&observation.targetCheckpoint.sequence==1,"Missing approved pre-send observation");
        String request=UUID.randomUUID().toString();
        String reason="Fixture explicitly records the missing business transaction";
        boolean interruptedCommit="REDIS_STREAMS".equals(target.productId())&&journal.settings.driver.startsWith("org.h2.");
        if(interruptedCommit){
            try(var c=journal.connect()){
                String trigger="CREATE TRIGGER "+journal.table("fixture_abort_skip")+" BEFORE UPDATE ON "
                        +journal.table(JdbcPublicationAttempt.TABLE)+" FOR EACH ROW CALL '"
                        +AbortPublicationSkip.class.getName()+"'";
                try(var statement=c.createStatement()){statement.execute(trigger);}
            }
            try{
                TransactionSkipRecovery.execute(config,store,id,evidence.hash,request,"fixture-operator",reason,true);
                throw new AssertionError("Skip unexpectedly committed despite injected journal failure");
            }catch(java.sql.SQLException interrupted){
                require(interrupted.getMessage().contains("FIXTURE_SKIP_COMMIT_INTERRUPTED"),
                        "Unexpected skip failure: "+interrupted.getMessage());
            }
            assertUnchanged(journal,before,publication,confirmed);
            require("PREPARED".equals(RecoveryLedger.plan(config,request,true).get("state")),
                    "Uncertain confirmation lost its durable intent");
            try{
                journal.resumePipeline(pause.errorGeneration);
                throw new AssertionError("An uncertain message skip allowed pipeline resume");
            }catch(IllegalStateException blocked){
                require("SKIP_RECOVERY_PENDING".equals(blocked.getMessage()),"Unexpected resume refusal");
            }
            try(var c=journal.connect();var statement=c.createStatement()){
                statement.execute("DROP TRIGGER "+journal.table("fixture_abort_skip"));
            }
        }
        var skipped=TransactionSkipRecovery.execute(config,store,id,evidence.hash,request,"fixture-operator",reason,true);
        require("COMPLETED".equals(skipped.state)&&"SKIPPED".equals(skipped.receipt.outcome)
                &&skipped.receipt.nativeGapNotice!=null,"Missing native skip outcome");
        require(Codec.encode(skipped.receipt).equals(Codec.encode(TransactionSkipRecovery.execute(config,store,id,evidence.hash,
                request,"fixture-operator",reason,true).receipt)),"Duplicate approval changed the terminal receipt");
        require(journal.subscriptions().stream().allMatch(sub->sub.acknowledged==2)
                &&confirmed.equals(publication.progress())&&publication.checkpoint().sequence==2
                &&request.equals(publication.checkpoint().skipOperation),"Skip changed the original native business cut");
        journal.verifySkippedCheckpoint(target.id,publication.checkpoint());
        try(var c=journal.connect();var query=c.prepareStatement("SELECT stream_seq FROM "+journal.table("publication")
                +" WHERE pipeline_id=? AND subscription_id=?")){
            query.setString(1,config.pipelineId);
            query.setString(2,target.id);
            try(var rows=query.executeQuery()){
                require(rows.next()&&rows.getLong(1)==1,"Skip manufactured an ordinary native receipt");
            }
        }
        if("REDIS_STREAMS".equals(target.productId())){
            var notice=skipped.receipt.nativeGapNotice;
            var uri=java.net.URI.create(target.url);
            try(var redis=new Jedis(uri.getHost(),uri.getPort())){
                var entries=redis.xrange(notice.plan().resource(),"-","+");
                require(entries.size()==(interruptedCommit?2:1),"Unexpected number of native skip notices");
                if(interruptedCommit)
                    require(entries.get(0).getFields().equals(entries.get(1).getFields()),"Skip event bytes changed after retry");
                require(entries.getFirst().getFields().containsValue(notice.noticeId()),"Native skip event ID differs");
            }
        }
        journal.resumePipeline(pause.errorGeneration);
        journal.resume(target.id,2);
        var lease=journal.claim("fixture-reopen",600_000);
        long acknowledged=publication.checkpoint().sequence;
        if(interruptedCommit){
            var notice=skipped.receipt.nativeGapNotice;
            var uri=java.net.URI.create(target.url);
            try(var redis=new Jedis(uri.getHost(),uri.getPort())){
                String resource=notice.plan().resource();
                byte[] original=redis.dump(resource);
                var confirmedId=new StreamEntryID(notice.transportProgress().split(":")[1]);
                require(redis.xdel(resource,confirmedId)==1,"Could not remove the exact held skip notice");
                try(var stillPaused=PipelineSinks.open(config,target,generation,journal,lease,acknowledged)){
                    var checkpoint=stillPaused.activate(lease.epoch);
                    require(checkpoint.sequence==2&&request.equals(checkpoint.skipOperation),"Missing native notice altered the local cut");
                    try{
                        stillPaused.prepare(lease.epoch,table);
                        throw new AssertionError("Recovered publisher ignored a missing skip notice");
                    }catch(IllegalStateException missing){
                        require("REDIS_STREAMS_RECOVERY_PUBLICATION_UNCERTAIN".equals(missing.getMessage()),
                                "Unexpected retained notice failure: "+missing.getMessage());
                    }
                }
                require(redis.del(resource)==1,"Could not remove the held skip stream");
                try(var stillPaused=PipelineSinks.open(config,target,generation,journal,lease,acknowledged)){
                    stillPaused.activate(lease.epoch);
                    try{
                        stillPaused.prepare(lease.epoch,table);
                        throw new AssertionError("Recovered publisher recreated a missing skip stream");
                    }catch(SyncFailure missing){
                        require("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED".equals(missing.code),
                                "Unexpected missing skip stream failure: "+missing.code);
                    }
                }
                require(!redis.exists(resource),"The missing skip stream was recreated");
                require(confirmed.equals(publication.progress())&&journal.subscriptions().stream().allMatch(sub->sub.acknowledged==2),
                        "Missing skip notice changed the native business receipt or the peer");
                require("OK".equals(redis.restore(resource,0,original,RestoreParams.restoreParams().replace())),
                        "Native skip backup did not restore");
                System.out.println("PASS REDIS_STREAMS refuses reopen without its exact committed skip notice and preserves both target cuts.");
            }
        }
        try(var sink=PipelineSinks.open(config,target,generation,journal,lease,acknowledged)){
            var checkpoint=sink.activate(lease.epoch);
            require(checkpoint.sequence==2&&request.equals(checkpoint.skipOperation),"Restart lost the durable gap");
            sink.prepare(lease.epoch,table);
            var next=append(journal,lease,table,generation,3,"after approved skip");
            sink.apply(lease.epoch,3,next);
            journal.acknowledge(lease,target.id,3);
            var applied=sink.checkpoint();
            require(applied.sequence==3&&applied.skipOperation==null,"Business continuation did not advance from the gap");
        }
        require(journal.subscriptions().stream().allMatch(sub->sub.acknowledged==(target.id.equals(sub.id)?3:2)),
                "Business continuation advanced the healthy sibling");
        require("COMPLETED".equals(RecoveryLedger.plan(config,request,false).get("state")),"Later business commit erased gap history");
        System.out.println("PASS "+target.productId()+" records a native skip notice, preserves the predecessor business receipt and resumes at the next transaction.");
    }

    public static final class AbortPublicationSkip implements org.h2.api.Trigger {
        @Override public void fire(java.sql.Connection c,Object[] oldRow,Object[] newRow)throws java.sql.SQLException{
            if(newRow[6]!=null)throw new java.sql.SQLException("FIXTURE_SKIP_COMMIT_INTERRUPTED");
        }
    }

    private static void measureCapacity(String productId,int rowCount)throws Exception{
        require(rowCount>=16&&rowCount<=2048,"Invalid analytical measurement size");
        PipelineConfig config=configuration(productId);
        require(config.targets.getFirst().product.materialized(),"Invalid analytical measurement profile");
        waitForDoris(config);
        var target=config.targets.getFirst();
        var table=table();
        String generation=UUID.randomUUID().toString();
        try(var journal=new JdbcJournal(config.journalSettings())){
            journal.initialize(config.fingerprint(),generation,config.subscribers());
            final long leaseMillis=60_000;
            var lease=journal.claim("analytical-capacity",leaseMillis);
            var heartbeatFailure=new java.util.concurrent.atomic.AtomicReference<Exception>();
            try(var scheduler=java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
                var sink=PipelineSinks.open(config,target,generation,journal,lease,0)){
                scheduler.scheduleAtFixedRate(()->{
                    try{journal.heartbeat(lease,leaseMillis);}
                    catch(Exception failure){heartbeatFailure.compareAndSet(null,failure);}
                },5,5,java.util.concurrent.TimeUnit.SECONDS);
                long snapshotStarted=System.nanoTime();
                sink.activate(lease.epoch);
                journal.saveSchema(lease,table);
                var snapshot=journal.beginSnapshot(lease,"source",table,position(0));
                int partSize=128;
                for(int first=1,part=0;first<=rowCount;first+=partSize,part++){
                    var rows=new java.util.ArrayList<List<Cell>>();
                    for(int id=first;id<Math.min(first+partSize,rowCount+1);id++)rows.add(capacityRow(id));
                    journal.appendSnapshot(lease,snapshot,part,rows);
                }
                journal.finishSnapshot(lease,snapshot);
                snapshot=journal.snapshot("source",table.id);
                sink.prepare(lease.epoch,table);
                sink.beginSnapshot(lease.epoch,table,snapshot);
                for(int index=0;index<snapshot.nextPart;index++){
                    var part=journal.snapshotParts("source",table.id,snapshot.snapshotId,index,1).getFirst();
                    sink.snapshotPart(lease.epoch,table,snapshot.snapshotId,part);
                }
                sink.finishSnapshot(lease.epoch,table,snapshot);
                String original=verifyCapacityRows(target,rowCount);
                long snapshotMillis=millisSince(snapshotStarted);

                long cdcStarted=System.nanoTime();
                var raw=new SourceTransaction();
                raw.id="fixture-analytical-capacity";
                raw.streamGeneration=generation;
                raw.position=position(1);
                for(int id=rowCount+1;id<=2*rowCount;id++){
                    var insert=new Change();
                    insert.operation=Change.Operation.INSERT;
                    insert.eventId=raw.id+":"+id;
                    insert.tableId=table.id;
                    insert.after=capacityRow(id);
                    raw.changes.add(insert);
                }
                require(journal.append(lease,raw)==1,"Unexpected analytical journal sequence");
                var committed=journal.normalize(lease,journal.read(target.id,1).getFirst(),Map.of(table.id,table),
                        Map.of(table.id,position(0)),(position,cut)->false);
                sink.apply(lease.epoch,1,committed);
                journal.acknowledge(lease,target.id,1);
                String resulting=verifyCapacityRows(target,2*rowCount);
                long cdcMillis=millisSince(cdcStarted);
                if(heartbeatFailure.get()!=null)throw heartbeatFailure.get();
                require(sink.checkpoint().sequence==1,"Native receipt did not acknowledge the capacity transaction");
                System.out.println("ANALYTICAL_CAPACITY "+Codec.encode(Map.of(
                        "product",productId,"snapshotRows",rowCount,"cdcRows",rowCount,
                        "snapshotMillis",snapshotMillis,"cdcMillis",cdcMillis,"snapshotDigest",original,
                        "resultDigest",resulting,"workerMaximumHeapBytes",Runtime.getRuntime().maxMemory(),
                        "workerVisibleCpus",Runtime.getRuntime().availableProcessors())));
            }
        }
    }

    private static List<Cell> capacityRow(int id){
        return List.of(Cell.value(Integer.toString(id)),Cell.value(Codec.sha256("analytical fixture row "+id).repeat(4)));
    }

    private static long millisSince(long start){
        return Math.max(1,java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start));
    }

    private static String verifyCapacityRows(PipelineConfig.Target target,int expected)throws Exception{
        String relation=target.mappings.get(DATABASE)+".orders";
        List<List<String>> observed="HIVE".equals(target.productId())
                ?readCapacityPage(target,"SELECT id AS fixture_id,payload AS fixture_payload FROM "+relation
                    +" ORDER BY id LIMIT "+(expected+1))
                :readCapacityKeyset(target,relation,expected);
        require(observed.size()==expected,"Analytical visible row count differs");
        for(int index=0;index<expected;index++){
            var exact=capacityRow(index+1);
            require(observed.get(index).equals(List.of(exact.get(0).value,exact.get(1).value)),
                    "Analytical visible content differs at row "+(index+1));
        }
        return Codec.sha256(Codec.encode(observed));
    }

    private static List<List<String>> readCapacityKeyset(PipelineConfig.Target target,String relation,int expected)throws Exception{
        var observed=new java.util.ArrayList<List<String>>();
        while(true){
            int after=observed.size();
            String statement="SELECT id AS fixture_id,payload AS fixture_payload FROM "+relation
                    +" WHERE id>"+after+" ORDER BY id LIMIT 256";
            var page=readCapacityPage(target,statement);
            if(page.isEmpty())break;
            require(after+page.size()<=expected,"Analytical visible row count exceeds expected count");
            for(int index=0;index<page.size();index++){
                require(page.get(index).getFirst().equals(Integer.toString(after+index+1)),
                        "Analytical readback has a missing, extra or duplicate identity");
            }
            observed.addAll(page);
        }
        var count=readCapacityPage(target,"SELECT COUNT(*) AS fixture_id,'count' AS fixture_payload FROM "+relation);
        require(count.equals(List.of(List.of(Integer.toString(expected),"count"))),
                "Analytical visible row count differs");
        return observed;
    }

    private static List<List<String>> readCapacityPage(PipelineConfig.Target target,String statement)throws Exception{
        return switch(target.productId()){
            case "CLICKHOUSE" -> {
                try(var sql=new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(target), PipelineConfig.legacyAnalyticalOptions(target)))){
                    var observed=new java.util.ArrayList<List<String>>();
                    for(var row:sql.query(statement).path("data"))observed.add(List.of(row.get(0).asText(),row.get(1).asText()));
                    yield observed;
                }
            }
            case "DORIS" -> {
                try(var sql=new DorisSqlClient(target.url,target.username,target.password,30_000)){
                    yield sql.query(statement).stream().map(MaterializedRecoveryAcceptance::capacityColumns).toList();
                }
            }
            case "HIVE" -> {
                try(var sql=new HiveSqlClient(target.url,target.username,target.password,300,1024*1024,16*1024*1024)){
                    yield sql.query(statement).stream().map(MaterializedRecoveryAcceptance::capacityColumns).toList();
                }
            }
            default -> throw new IllegalArgumentException("Expected an analytical target");
        };
    }

    private static List<String> capacityColumns(Map<String,String> row){
        var keys=new java.util.HashMap<String,String>();
        row.forEach((key,value)->keys.put(key.substring(key.lastIndexOf('.')+1).toLowerCase(java.util.Locale.ROOT),value));
        return List.of(keys.get("fixture_id"),keys.get("fixture_payload"));
    }

    private static void verifyMissingAnalyticalReceipt(PipelineConfig config,PipelineConfig.Target target,
                                                        JdbcJournal journal,Journal.FailureReview before,
                                                        JdbcPublicationStore publication,String confirmed,
                                                        String generation,TableSchema table)throws Exception{
        String[] fields=confirmed.split(":");
        String id="CLICKHOUSE".equals(target.productId())
                ?new String(java.util.Base64.getUrlDecoder().decode(fields[1]),java.nio.charset.StandardCharsets.UTF_8)
                :fields["HIVE".equals(target.productId())?2:1];
        require(id.matches("[a-zA-Z0-9_./-]+"),"Fixture receipt identifier must be SQL safe");
        String suffix=Codec.sha256(config.pipelineId+":"+target.id);
        String root=target.metadataSchema+"."+switch(target.productId()){
            case "CLICKHOUSE" -> "rm_ch_"+suffix;
            case "DORIS" -> "rm_doris_"+suffix.substring(0,48);
            case "HIVE" -> "rm_hive_"+suffix.substring(0,48);
            default -> throw new IllegalArgumentException("Expected an analytical target");
        };
        String filter=" WHERE kind='RECEIPT' AND id='"+id+"'";
        switch(target.productId()){
            case "CLICKHOUSE" -> {
                try(var sql=new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(target), PipelineConfig.legacyAnalyticalOptions(target)))){
                    sql.execute("ALTER TABLE "+root+" DELETE"+filter+" SETTINGS mutations_sync=2");
                }
            }
            case "DORIS" -> {
                try(var sql=new DorisSqlClient(target.url,target.username,target.password,30_000)){
                    sql.execute("DELETE FROM "+root+filter);
                }
            }
            case "HIVE" -> {
                try(var sql=new HiveSqlClient(target.url,target.username,target.password,120,1024*1024,16*1024*1024)){
                    sql.execute("SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager");
                    sql.execute("SET hive.support.concurrency=true");
                    sql.execute("DELETE FROM "+root+filter);
                }
            }
            default -> throw new IllegalArgumentException("Expected an analytical target");
        }
        String expected=target.productId()+"_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED";
        expectMissingReceipt(target,expected,()->DestinationReceiptReview.inspect(config,target.id,1));
        expectMissingReceipt(target,expected,()->{
            ConfirmedPublisher writer=switch(target.productId()){
                case "CLICKHOUSE" -> new ClickHouseMaterializer(ClickHouseTargetProvider.nativeSettings(config.analyticalSettings(target,generation)));
                case "DORIS" -> new DorisMaterializer(DorisTargetProvider.nativeSettings(config.analyticalSettings(target,generation)));
                case "HIVE" -> new HiveMaterializer(HiveTargetProvider.settings(config.analyticalSettings(target,generation)));
                default -> throw new IllegalArgumentException("Expected an analytical target");
            };
            try(writer){
                writer.resumeProgress(confirmed);
                writer.require(Set.of(MessageSink.channel(target.mappings.get(DATABASE),table)));
            }
        });
        assertUnchanged(journal,before,publication,confirmed);
        String view=target.mappings.get(DATABASE)+"."+table.name;
        require(readCapacityPage(target,"SELECT id AS fixture_id,payload AS fixture_payload FROM "+view)
                .equals(List.of(List.of("1","native predecessor"))),"A missing receipt changed visible rows");
        System.out.println("PASS "+target.productId()+" blocks review and publisher reopen after deleting the exact native COMMIT receipt. Visible rows and both ACKs remain at their original cuts.");
    }

    @FunctionalInterface
    private interface ReceiptCheck {void run()throws Exception;}

    private static void expectMissingReceipt(PipelineConfig.Target target,String code,ReceiptCheck check)throws Exception{
        try{
            check.run();
            throw new AssertionError(target.product+" accepted a missing native receipt");
        }catch(IllegalStateException|io.github.rivomesh.SyncFailure error){
            String actual=error instanceof io.github.rivomesh.SyncFailure failure?failure.code:error.getMessage();
            require(code.equals(actual),"Unexpected refusal after native receipt removal: "+actual);
        }
    }

    private static void verifyGapNotice(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                        Journal.FailureReview before,JdbcPublicationStore publication,String confirmed)throws Exception{
        var reviewed=DestinationGapNotice.review(config,target.id,1);
        String approval=(String)reviewed.get("sha256");
        java.nio.file.Path cliConfig=null;
        if("REDIS_STREAMS".equals(target.productId())){
            cliConfig=java.nio.file.Path.of(config.journal.path).resolveSibling("gap-notice.yml");
            new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory())
                    .writeValue(cliConfig.toFile(),config);
            var cliPlan=gapCommand("plan-destination-gap",cliConfig,target.id,"1");
            require(approval.equals(cliPlan.path("sha256").asText()),"CLI signed a different native cut");
        }
        var plan=(DestinationGapNotice.Plan)reviewed.get("plan");
        require(plan.failedSequence()==2&&plan.acknowledgedSequence()==1,"Gap notice has an incorrect cut");
        try{
            DestinationGapNotice.dispatch(config,target.id,1,"0".repeat(64),()->{});
            throw new AssertionError("An unapproved scope was published");
        }catch(IllegalStateException refused){
            require("DESTINATION_GAP_APPROVAL_CHANGED".equals(refused.getMessage()),"Unexpected gap approval refusal");
        }
        var authorizationChecks=new java.util.concurrent.atomic.AtomicInteger();
        try{
            DestinationGapNotice.dispatch(config,target.id,1,approval,()->{
                if(authorizationChecks.incrementAndGet()==4)throw new SecurityException("FIXTURE_RESULT_LOST");
            });
            throw new AssertionError("Expected the first broker confirmation to lose its journal commit");
        }catch(SecurityException interrupted){
            require("FIXTURE_RESULT_LOST".equals(interrupted.getMessage()),"Unexpected interrupted notice result");
        }
        assertUnchanged(journal,before,publication,confirmed);
        var result=DestinationGapNotice.dispatch(config,target.id,1,approval,()->{});
        var receipt=(DestinationGapNotice.Receipt)result.get("receipt");
        require("BROKER_CONFIRMED".equals(result.get("state"))&&receipt.noticeId().equals(reviewed.get("noticeId"))
                &&receipt.plan().equals(plan)&&receipt.transportProgress()!=null,"The broker did not confirm the exact notice");
        var replay=DestinationGapNotice.dispatch(config,target.id,1,approval,()->{});
        require("REPLAYED".equals(replay.get("state"))&&receipt.equals(replay.get("receipt")),
                "An idempotent retry changed its native receipt");
        assertUnchanged(journal,before,publication,confirmed);
        if("RABBITMQ".equals(target.productId()))verifyRabbitNotice(target,receipt);
        if("REDIS_STREAMS".equals(target.productId())){
            var cliReplay=gapCommand("dispatch-destination-gap",cliConfig,target.id,"1",approval);
            require("REPLAYED".equals(cliReplay.path("state").asText())
                    &&receipt.noticeId().equals(cliReplay.path("receipt").path("noticeId").asText()),
                    "CLI did not return the exact stored receipt");
            verifyRedisNotice(target,receipt);
        }
        switch(target.productId()){
            case "NATS_JETSTREAM" -> verifyJetStreamNotice(target,receipt);
            case "ACTIVEMQ_CLASSIC" -> verifyClassicNotice(target,receipt);
            case "ACTIVEMQ_ARTEMIS" -> verifyArtemisNotice(target,receipt);
            case "PULSAR" -> verifyPulsarNotice(target,receipt);
            case "ROCKETMQ" -> verifyRocketNotice(target,receipt);
            default -> { }
        }
        assertUnchanged(journal,before,publication,confirmed);
        System.out.println("PASS "+target.productId()+" sends a dedicated reviewed gap notice, replays its receipt and preserves both business ACKs.");
    }

    private static com.fasterxml.jackson.databind.JsonNode gapCommand(String command,java.nio.file.Path config,
                                                                      String... arguments)throws Exception{
        var app=java.nio.file.Path.of(DestinationGapNotice.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var invocation=new java.util.ArrayList<>(List.of("java","-Xmx128m","-jar",app.toString(),command,config.toString()));
        invocation.addAll(List.of(arguments));
        var result=new ProcessBuilder(invocation).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try{
            require(result.waitFor(20,java.util.concurrent.TimeUnit.SECONDS)&&result.exitValue()==0,
                    "The destination gap CLI did not complete");
            return Codec.JSON.readTree(result.getInputStream().readAllBytes());
        }finally{
            if(result.isAlive())result.destroyForcibly();
        }
    }

    private static void verifyRedisNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt){
        var uri=java.net.URI.create(target.url);
        String stream=receipt.plan().resource();
        try(var redis=new Jedis(uri.getHost(),uri.getPort())){
            String group="incident-processing";
            redis.xgroupCreate(stream,group,new StreamEntryID(0,0),false);
            var selection=Map.of(stream,StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY);
            var pending=redis.xreadGroupAsMap(group,"replacement",
                    XReadGroupParams.xReadGroupParams().count(8),selection).get(stream);
            require(pending.size()==2,"Redis should contain each broker-confirmed attempt after one lost response");
            var handled=new java.util.HashSet<String>();
            for(var record:pending){
                var fields=record.getFields();
                String id=fields.get("rivomesh_event_id");
                require(receipt.noticeId().equals(id)&&receipt.payloadSha256().equals(Codec.sha256(fields.get("body"))),
                        "Redis recovery envelope differs from the approved notice");
                handled.add(id);
                require(redis.xack(stream,group,record.getID())==1,"Redis notice consumption was not acknowledged");
            }
            require(handled.size()==1&&redis.xpending(stream,group).getTotal()==0,
                    "Redis consumers could not settle the repeated notification as one incident");
        }
        System.out.println("PASS REDIS_STREAMS lost-confirmation retry produces one incident ID across both native records.");
    }

    private static void verifyContent(DestinationGapNotice.Receipt receipt,String id,byte[] bytes){
        require(receipt.noticeId().equals(id)&&receipt.payloadSha256().equals(Codec.sha256(bytes)),
                "Native notice bytes or stable id differ from approval");
    }

    private static void verifyJetStreamNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        try(var connection=io.nats.client.Nats.connect(target.url)){
            var management=connection.jetStreamManagement();
            String stream=receipt.plan().resource();
            var state=management.getStreamInfo(stream).getStreamState();
            require(state.getMsgCount()==1,"JetStream did not deduplicate an immediate retry");
            var options=io.nats.client.PullSubscribeOptions.builder().stream(stream).durable("gap-reader").build();
            var subscription=connection.jetStream().subscribe(stream+".notice",options);
            var records=subscription.fetch(2,java.time.Duration.ofSeconds(2));
            require(records.size()==1,"The durable JetStream subscriber did not read one retained notice");
            var message=records.getFirst();
            verifyContent(receipt,message.getHeaders().getFirst("Nats-Msg-Id"),message.getData());
            message.ackSync(java.time.Duration.ofSeconds(3));
            require(management.getConsumerInfo(stream,"gap-reader").getAckFloor().getStreamSequence()==state.getFirstSequence(),
                    "JetStream did not persist the consumer acknowledgment");
        }
        System.out.println("PASS NATS_JETSTREAM deduplicates immediately and records the durable consumer acknowledgment.");
    }

    private static void verifyRabbitNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        var factory=new com.rabbitmq.client.ConnectionFactory();
        factory.setUri(target.url);
        factory.setUsername(target.username);
        factory.setPassword(target.password);
        try(var connection=factory.newConnection();var channel=connection.createChannel()){
            String queue=receipt.plan().resource();
            require(channel.messageCount(queue)==2,"RabbitMQ must retain both confirmed attempts");
            var first=channel.basicGet(queue,false);
            verifyContent(receipt,first.getProps().getMessageId(),first.getBody());
            channel.basicNack(first.getEnvelope().getDeliveryTag(),false,true);
            var processed=new java.util.HashSet<String>();
            boolean redelivered=false;
            for(int i=0;i<2;i++){
                var message=channel.basicGet(queue,false);
                require(message!=null,"RabbitMQ notice backlog was lost");
                verifyContent(receipt,message.getProps().getMessageId(),message.getBody());
                processed.add(message.getProps().getMessageId());
                redelivered|=message.getEnvelope().isRedeliver();
                channel.basicAck(message.getEnvelope().getDeliveryTag(),false);
            }
            require(redelivered&&processed.size()==1&&channel.messageCount(queue)==0,
                    "RabbitMQ failed to settle the exact redelivered backlog");
        }
        System.out.println("PASS RABBITMQ requeues, deduplicates and manually acknowledges both confirmed notice attempts.");
    }

    private static void verifyClassicNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        var uri=java.net.URI.create(target.url);
        var factory=new org.apache.activemq.ActiveMQConnectionFactory("tcp://"+uri.getHost()+":"+uri.getPort()
                +"?connectionTimeout=3000&soTimeout=3000");
        factory.setWatchTopicAdvisories(false);
        var connection=factory.createConnection(target.username,target.password);
        try{
            var session=connection.createSession(true,io.github.rivomesh.classic.internal.jms.Session.SESSION_TRANSACTED);
            var queue=session.createQueue(receipt.plan().resource());
            var consumer=session.createConsumer(queue,io.github.rivomesh.transport.classic.ClassicTransport.EVENT_SELECTOR);
            connection.start();
            for(int i=0;i<2;i++){
                var message=(io.github.rivomesh.classic.internal.jms.BytesMessage)consumer.receive(3000);
                require(message!=null&&message.getBodyLength()<=MESSAGE_BYTES,"Classic retained notice missing");
                byte[] data=new byte[(int)message.getBodyLength()];
                require(message.readBytes(data)==data.length,"Classic read only part of the native body");
                verifyContent(receipt,message.getStringProperty("rivomesh_event_id"),data);
            }
            session.commit();
            require(consumer.receive(500)==null,"Classic received unsolicited notice after committed consumption");
        }finally{connection.close();}
        System.out.println("PASS ACTIVEMQ_CLASSIC commits consumption of two equivalent native messages under one notice id.");
    }

    private static void verifyArtemisNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        var uri=java.net.URI.create(target.url);
        var route=new org.apache.activemq.artemis.api.core.TransportConfiguration(
                org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory.class.getName(),
                Map.of("host",uri.getHost(),"port",uri.getPort(),"useEpoll",false,"useKQueue",false,"nioRemotingThreads",1));
        try(var locator=org.apache.activemq.artemis.api.core.client.ActiveMQClient.createServerLocatorWithoutHA(route)){
            locator.setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1)
                    .setInitialConnectAttempts(1).setReconnectAttempts(0).setCallTimeout(3000).setConsumerWindowSize(0).setBlockOnAcknowledge(true);
            String queue=receipt.plan().resource(),filter="rivomesh_event_id IS NOT NULL";
            var processed=new java.util.HashSet<String>();
            try(var factory=locator.createSessionFactory()){
                try(var session=factory.createSession(target.username,target.password,false,true,true,false,0);
                    var consumer=session.createConsumer(queue,filter)){
                    session.start();
                    for(int i=0;i<2;i++){
                        require(processed.add(acknowledgeArtemisNotice(consumer,receipt))==(i==0),
                                "Artemis retry should match the original notice ID");
                    }
                    require(consumer.receive(500)==null,"Artemis retained an unexpected third attempt");
                }
                try(var recovered=factory.createSession(target.username,target.password,false,true,true,false,0);
                    var consumer=recovered.createConsumer(queue,filter)){
                    recovered.start();
                    // An Artemis non-destructive queue retains acknowledged records for a fresh cursor.
                    for(int i=0;i<2;i++)require(!processed.add(acknowledgeArtemisNotice(consumer,receipt)),
                            "Artemis replay introduced a different notice ID");
                    require(consumer.receive(500)==null,"Artemis replay crossed the retained notice range");
                }
            }
        }
        System.out.println("PASS ACTIVEMQ_ARTEMIS acknowledges both exact durable attempts and deduplicates their replay on a fresh non-destructive cursor.");
    }

    private static String acknowledgeArtemisNotice(org.apache.activemq.artemis.api.core.client.ClientConsumer consumer,
                                                   DestinationGapNotice.Receipt receipt)throws Exception{
        var message=consumer.receive(3000);
        require(message!=null&&message.isDurable(),"Artemis retained notice missing");
        byte[] bytes=new byte[message.getBodyBuffer().readableBytes()];
        message.getBodyBuffer().readBytes(bytes);
        String id=message.getStringProperty("rivomesh_event_id");
        verifyContent(receipt,id,bytes);
        message.acknowledge();
        return id;
    }

    private static void verifyPulsarNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        var seconds=java.util.concurrent.TimeUnit.SECONDS;
        try(var client=org.apache.pulsar.client.api.PulsarClient.builder()
                .serviceUrl(target.url).operationTimeout(5,seconds).build()){
            var builder=client.newConsumer(org.apache.pulsar.client.api.Schema.BYTES)
                    .topic(receipt.plan().resource()).subscriptionName("gap-reader")
                    .subscriptionInitialPosition(org.apache.pulsar.client.api.SubscriptionInitialPosition.Earliest)
                    .acknowledgmentGroupTime(0,seconds).isAckReceiptEnabled(true);
            try(var consumer=builder.subscribe()){
                for(int i=0;i<2;i++){
                    var message=consumer.receive(5,seconds);
                    require(message!=null,"Pulsar lost a confirmed notice while replaying");
                    verifyContent(receipt,message.getProperty("rivomesh_event_id"),message.getData());
                    consumer.acknowledge(message);
                }
            }
            try(var recovered=builder.subscribe()){
                require(recovered.receive(1,seconds)==null,"Pulsar durable subscription did not preserve its acknowledgment");
            }
        }
        System.out.println("PASS PULSAR acknowledges two native attempts and reopens the settled durable subscription.");
    }

    private static void verifyRocketNotice(PipelineConfig.Target target,DestinationGapNotice.Receipt receipt)throws Exception{
        var uri=java.net.URI.create(target.url);
        String topic=receipt.plan().resource();
        var queue=new org.apache.rocketmq.common.message.MessageQueue(topic,target.messaging.broker,0);
        String group="gap-reader-"+UUID.randomUUID();
        var admin=new org.apache.rocketmq.client.producer.DefaultMQProducer(group+"-fixture");
        admin.setInstanceName(UUID.randomUUID().toString());
        admin.setNamesrvAddr(uri.getAuthority());
        admin.setVipChannelEnabled(false);
        admin.start();
        try{
            var nativeClient=admin.getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
            var nativeBroker=nativeClient.getBrokerClusterInfo(5000).getBrokerAddrTable().get(queue.getBrokerName());
            require(nativeBroker!=null&&nativeBroker.getBrokerAddrs().get(0L)!=null,"RocketMQ master was not registered");
            var subscription=new org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig();
            subscription.setGroupName(group);
            nativeClient.createSubscriptionGroup(nativeBroker.getBrokerAddrs().get(0L),subscription,5000);
        }finally{admin.shutdown();}
        var client=openRocketReader(uri,group);
        try{
            require(client.maxOffset(queue)==3,"RocketMQ expected the ownership marker and two notice attempts");
            client.getDefaultMQPullConsumerImpl().updateConsumeOffsetToBroker(queue,1,false);
            for(long offset=1;offset<=2;offset++){
                var result=client.pull(queue,"*",offset,1,5000);
                require(result.getPullStatus()==org.apache.rocketmq.client.consumer.PullStatus.FOUND
                        &&result.getMsgFoundList().size()==1,"RocketMQ lost a confirmed native offset");
                var message=result.getMsgFoundList().getFirst();
                require(message.getQueueOffset()==offset&&topic.equals(message.getTopic()),"RocketMQ native notice route differs");
                verifyContent(receipt,message.getUserProperty("rivomesh_event_id"),message.getBody());
            }
            require(client.fetchConsumeOffset(queue,true)==1,"RocketMQ advanced the offset before acknowledgment");
            client.getDefaultMQPullConsumerImpl().updateConsumeOffsetToBroker(queue,3,false);
        }finally{client.shutdown();}
        var recovered=openRocketReader(uri,group);
        try{
            require(recovered.fetchConsumeOffset(queue,true)==3,"RocketMQ consumer did not reopen at the committed offset");
        }finally{recovered.shutdown();}
        System.out.println("PASS ROCKETMQ verifies both exact notice attempts and reopens at the committed native group offset.");
    }

    private static org.apache.rocketmq.client.consumer.DefaultMQPullConsumer openRocketReader(java.net.URI uri,String group)throws Exception{
        var client=new org.apache.rocketmq.client.consumer.DefaultMQPullConsumer(group);
        client.setInstanceName(UUID.randomUUID().toString());
        client.setNamesrvAddr(uri.getAuthority());
        client.setVipChannelEnabled(false);
        client.start();
        return client;
    }

    private static void refuseMissingRabbitPredecessor(PipelineConfig config,PipelineConfig.Target target,
                                                       String generation,String confirmed)throws Exception{
        String binding=MessagePublishers.binding(config.pipelineId,target.id,generation);
        String receiptStream="rivomesh.receipts."+Codec.sha256(binding);
        String queue=target.mappings.get(DATABASE)+".__transactions";
        var factory=new com.rabbitmq.client.ConnectionFactory();
        factory.setUri(target.url);
        factory.setUsername(target.username);
        factory.setPassword(target.password);
        var message=new ConfirmedPublisher.Message();
        message.destination=queue;
        message.id="new-transaction";
        message.headers.put("rivomesh_kind","BEGIN");
        message.body=new byte[]{123,125};
        try(var admin=factory.newConnection();var channel=admin.createChannel();
            var publisher=MessagePublishers.open(target, binding)){
            publisher.resumeProgress(confirmed);
            publisher.require(java.util.Set.of(queue));
            channel.queueDelete(receiptStream);
            requireRabbitRefusal(publisher,message,confirmed);
            try(var reopened=MessagePublishers.open(target, binding)){
                reopened.prepare(java.util.Set.of(queue));
                reopened.resumeProgress(confirmed);
                requireRabbitRefusal(reopened,message,confirmed);
            }
            require(channel.messageCount(queue)==0,"RabbitMQ published new data without its preceding receipt");
        }
        System.out.println("PASS RABBITMQ refuses a missing and same-name replacement receipt stream without publishing or changing ACKs.");
    }

    private static void requireRabbitRefusal(ConfirmedPublisher publisher,ConfirmedPublisher.Message message,
                                              String original)throws Exception{
        try{
            publisher.publish(List.of(message));
            throw new AssertionError("RabbitMQ published without a native predecessor");
        }catch(io.github.rivomesh.SyncFailure error){
            require("RABBIT_PRECEDING_RECEIPT_LOST".equals(error.code)&&!error.retryable
                    &&original.equals(publisher.confirmedProgress()),"RabbitMQ changed the previous confirmation");
        }
    }

    private static void drainRabbitBusiness(PipelineConfig.Target target) throws Exception {
        var factory=new com.rabbitmq.client.ConnectionFactory();
        factory.setUri(target.url);
        factory.setUsername(target.username);
        factory.setPassword(target.password);
        String queue=target.mappings.get(DATABASE)+".__transactions";
        try(var connection=factory.newConnection();var reader=connection.createChannel()){
            boolean commit=false;
            com.rabbitmq.client.GetResponse message;
            while((message=reader.basicGet(queue,false))!=null){
                if("COMMIT".equals(message.getProps().getHeaders().get("rivomesh_kind").toString()))commit=true;
                reader.basicAck(message.getEnvelope().getDeliveryTag(),false);
            }
            require(commit&&reader.messageCount(queue)==0,"RabbitMQ business COMMIT was not consumed");
        }
        System.out.println("PASS RABBITMQ business COMMIT was consumed and ACKed before the receipt review.");
    }

    private static void waitForDoris(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        if (!"DORIS".equals(target.productId())) return;
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(4);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try (var sql = new DorisSqlClient(target.url, target.username, target.password, 3_000)) {
                if (sql.query("SHOW BACKENDS").stream().anyMatch(row -> "true".equalsIgnoreCase(row.get("Alive")))) return;
            } catch (Exception waiting) {
                last = waiting;
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("Doris started without a live native backend", last);
    }

    private static PipelineConfig configuration(String productId) throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        var config = new PipelineConfig();
        config.pipelineId = "native-materialized-" + suffix;
        config.databases = List.of(DATABASE);
        config.source.clusterId = "fixture-source";
        config.source.username = "fixture";
        config.journal.path = Files.createTempDirectory("rivomesh-materialized-review-").resolve("journal").toString();
        String externalJournal=System.getenv("RIVOMESH_RECEIPT_EXTERNAL_JOURNAL");
        if(externalJournal!=null&&!externalJournal.isBlank()){
            require("REDIS_STREAMS".equals(productId),"Expected Redis for the external journal profile");
            config.journal.mode="EXTERNAL";
            String journalProduct = externalJournal.toUpperCase(java.util.Locale.ROOT);
            config.journal.product=TargetProduct.fromName(journalProduct);
            config.journal.url=switch(journalProduct){
                case "POSTGRESQL" -> "jdbc:postgresql://journal-postgresql:5432/receipts?connectTimeout=3";
                case "MYSQL" -> "jdbc:mysql://journal-mysql:3306/receipts?connectTimeout=3000&useSSL=false&allowPublicKeyRetrieval=true";
                default -> throw new IllegalArgumentException("Unknown external journal product");
            };
            config.journal.namespace="receipts";
            config.journal.username="fixture";
            config.journal.password="ReceiptFixture-Test";
        }
        var target = new PipelineConfig.Target();
        target.id = DESTINATION;
        target.setProductId(productId);
        target.metadataSchema = "meta_" + suffix;
        target.mappings = Map.of(DATABASE, "copy_" + suffix);
        switch (productId) {
            case "CLICKHOUSE" -> {
                target.url = "http://clickhouse:8123";
                target.username = "rivomesh";
                target.password = "ClickHouse@Test123";
                target.setLegacyAnalyticalGroup("clickhouse", Codec.JSON.createObjectNode().put("maxMessageBytes", MESSAGE_BYTES));
            }
            case "DORIS" -> {
                target.url = "jdbc:mysql://doris:9030/?useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=5000";
                target.username = "root";
                target.password = "";
                target.setLegacyAnalyticalGroup("doris", Codec.JSON.createObjectNode().put("loadUrl", "http://doris:8040")
                        .put("replicas", 1).put("buckets", 1).put("maxMessageBytes", MESSAGE_BYTES));
            }
            case "HIVE" -> {
                target.url = "jdbc:hive2://hive:10000/default;auth=noSasl";
                target.username = "hive";
                target.password = "";
                target.setLegacyAnalyticalGroup("hive", Codec.JSON.createObjectNode().put("maxMessageBytes", MESSAGE_BYTES));
            }
            case "ACTIVEMQ_ARTEMIS" -> {
                target.url="artemis://artemis:61616";
                target.username="rivomesh";
                target.password="Artemis@Test123";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.stream="rivomesh";
                target.messaging.broker="rivomesh-artemis";
                target.messaging.requestTimeoutMillis=5000;
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            case "ACTIVEMQ_CLASSIC" -> {
                target.url="activemq://classic:61616";
                target.username="admin";
                target.password="Classic@Test123";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.stream="rivomesh";
                target.messaging.broker="rivomesh-core";
                target.messaging.adminUrl="http://classic:8161/api/jolokia/";
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            case "NATS_JETSTREAM", "REDIS_STREAMS" -> {
                target.url = "REDIS_STREAMS".equals(productId) ? "redis://redis:6379/0" : "nats://nats:4222";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.stream="receipt_"+suffix;
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            case "RABBITMQ" -> {
                target.url="amqp://rabbit:5672";
                target.username="receipt_fixture";
                target.password="Fixture-Only-Receipt";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.adminUrl="http://rabbit:15672";
                target.messaging.setLegacyBrokerOption("rabbitReceiptStream",io.github.rivomesh.cdc.Codec.JSON.valueToTree(true));
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            case "PULSAR" -> {
                target.url="pulsar://pulsar:6650";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.topic="persistent://public/default/receipt_"+suffix;
                target.messaging.cluster="standalone";
                target.messaging.adminUrl="http://pulsar:8080";
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            case "ROCKETMQ" -> {
                target.url="rocketmq://rocketnamesrv:9876";
                target.messaging=new PipelineConfig.Messaging();
                target.messaging.topic="receipt_events";
                target.messaging.cluster="RivomeshTest";
                target.messaging.broker="rivomesh-broker";
                target.messaging.requestTimeoutMillis=5000;
                target.messaging.maxMessageBytes=MESSAGE_BYTES;
            }
            default -> throw new IllegalArgumentException("Expected a destination with native receipt review");
        }
        if(target.messaging!=null){
            target.messaging.gapNotice=true;
            target.messaging.retainPublicationAttempts="1".equals(System.getenv("RIVOMESH_FIXTURE_ATTEMPTS"));
        }
        var peer = new PipelineConfig.Target();
        peer.id = PEER;
        peer.product = TargetProduct.fromName("POSTGRESQL");
        peer.url = "jdbc:postgresql://127.0.0.1:1/fixture";
        peer.username = "fixture";
        peer.mappings = Map.of(DATABASE, "peer_" + suffix);
        config.targets = List.of(target, peer);
        config.validate();
        config.prepareLocalDirectory();
        return config;
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.database = DATABASE;
        table.name = "orders";
        table.id = TableSchema.identity(DATABASE, "", table.name);
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        var payload = new TableSchema.Column();
        payload.name = "payload";
        payload.type = TableSchema.Type.STRING;
        table.columns = List.of(id, payload);
        table.primaryKey = List.of(id.name);
        return table;
    }

    private static SourceTransaction append(JdbcJournal journal, Journal.Lease lease, TableSchema table,
                                             String generation, int sequence, String payload) throws Exception {
        var raw = new SourceTransaction();
        raw.id = "fixture-transaction-" + sequence;
        raw.streamGeneration = generation;
        raw.position = position(sequence);
        var row = new Change();
        row.operation = Change.Operation.INSERT;
        row.eventId = raw.id + ":0";
        row.tableId = table.id;
        row.after = List.of(Cell.value(Integer.toString(sequence)), Cell.value(payload));
        raw.changes.add(row);
        require(journal.append(lease, raw) == sequence, "Unexpected stream sequence");
        return journal.normalize(lease, journal.read(DESTINATION, 1).getFirst(), Map.of(table.id, table),
                Map.of(table.id, position(0)), (position, baseline) -> false);
    }

    private static SourcePosition position(int sequence) {
        String server = "25b043c4-e42d-41ad-960f-53a7f0958a73";
        return new SourcePosition(1, "MYSQL", "fixture-source", Map.of("gtidSet", server + ":1-" + (sequence + 1),
                "serverUuid", server, "file", "binlog.000001", "offset", Integer.toString(104 + sequence)));
    }

    private static void assertUnchanged(JdbcJournal journal, Journal.FailureReview before,
                                        JdbcPublicationStore publication, String progress) throws Exception {
        var after = journal.inspectFailure(DESTINATION, 1, 100_000);
        require(before.rawHash.equals(after.rawHash) && before.normalizedHash.equals(after.normalizedHash)
                && progress.equals(publication.progress()) && publication.checkpoint().sequence == 1
                && journal.subscriptions().stream().allMatch(sub -> sub.acknowledged == (DESTINATION.equals(sub.id) ? 1 : 2)),
                "Review changed a source transaction or destination progress");
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
