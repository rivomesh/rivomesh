package io.github.rivomesh;

import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.cdc.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named="sync.clickhouse.integration",matches="true")
class ClickHousePipelineIntegrationTest {
    @TempDir Path directory;PipelineConfig config;Process worker;Path log;
    void start() throws Exception { start(System.getProperty("sync.test.jar")); }

    private void start(String artifact) throws Exception {
        Path file = directory.resolve("task.yml");
        new ObjectMapper(new YAMLFactory()).writeValue(file.toFile(), config);
        log = directory.resolve("worker-" + UUID.randomUUID() + ".log");
        worker = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-Xmx256m", "-jar", artifact,
                "run", file.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }
    void kill()throws Exception{if(worker!=null&&worker.isAlive()){worker.destroyForcibly();assertTrue(worker.waitFor(10,TimeUnit.SECONDS));}}
    interface Condition{boolean get()throws Exception;}
    void await(Condition condition)throws Exception{long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(Long.getLong("sync.clickhouse.wait.seconds", 90));Exception last=null;while(System.nanoTime()<end){if(worker!=null&&!worker.isAlive())fail(new String(Files.readAllBytes(log),StandardCharsets.UTF_8));try{if(condition.get())return;}catch(Exception failure){last=failure;}Thread.sleep(150);}fail("Timed out "+(last==null?"":last.getClass().getName())+"\n"+new String(Files.readAllBytes(log),StandardCharsets.UTF_8));}
    ClickHouseHttpClient client()throws Exception{return new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(config.targets.get(0)), PipelineConfig.legacyAnalyticalOptions(config.targets.get(0))));}
    long count(String name,String where)throws Exception{try(ClickHouseHttpClient c=client()){return c.query("SELECT count() FROM "+ClickHouseMaterializer.q(config.targets.get(0).mappings.get(config.databases.get(0)))+"."+ClickHouseMaterializer.q(name)+" WHERE "+where).path("data").get(0).get(0).asLong();}}
    long pgCount(String where)throws Exception{PipelineConfig.Target t=config.targets.get(1);try(Connection c=JdbcConnections.open("org.postgresql.Driver",t.url,t.username,t.password);Statement s=c.createStatement();ResultSet r=s.executeQuery("SELECT count(*) FROM "+Sql.pg(t.mappings.get(config.databases.get(0)))+".items WHERE "+where)){r.next();return r.getLong(1);}}
    long last(JdbcJournal j)throws Exception{return ((Number)j.status().get("lastSequence")).longValue();}
    long ack(JdbcJournal j,String id)throws Exception{return j.subscriptions().stream().filter(s->s.id.equals(id)).findFirst().get().acknowledged;}
    private String configureTargets()throws Exception{
        ClusterHarness.Fixture base=ClusterHarness.config();String db=base.source.database;config=new PipelineConfig();config.pipelineId=db;config.source=base.source;config.databases=Collections.singletonList(db);config.journal.path=directory.resolve("journal").toString();config.chunkSize=1;config.leaseMillis=5000;config.heartbeatMillis=300;config.pollIntervalMillis=100;config.retryDelayMillis=300;
        PipelineConfig.Target ch=new PipelineConfig.Target();ch.id="clickhouse";ch.setProductId("CLICKHOUSE");ch.url="http://clickhouse:8123";ch.username="rivomesh";ch.password="ClickHouse@Test123";ch.metadataSchema=db+"_meta";ch.mappings.put(db,db+"_ch");ch.setLegacyAnalyticalGroup("clickhouse", Model.JSON.createObjectNode()
                .put("secondaryIndexes", "DATA_SKIPPING").put("requestTimeoutMillis", 3000));config.targets.add(ch);
        PipelineConfig.Target pg=new PipelineConfig.Target();pg.id="postgres";pg.product=TargetProduct.fromName("POSTGRESQL");pg.url="jdbc:postgresql://postgres:5432/sync_test?connectTimeout=3&socketTimeout=10";pg.username="sync_test";pg.password=ClusterHarness.PASSWORD;pg.metadataSchema=db+"_pg_meta";pg.mappings.put(db,db+"_pg");config.targets.add(pg);config.validate();
        return db;
    }
    @Test void mysqlSnapshotCdcIndependentOutageWorkerKillAndTargetLoss()throws Exception{
        String db=configureTargets();PipelineConfig.Target ch=config.targets.get(0);
        String items=Sql.quoteCatalogIdentifier("MYSQL", db)+".items",duplicates=Sql.quoteCatalogIdentifier("MYSQL", db)+".duplicates";ClusterHarness.sql("mysql","CREATE DATABASE "+Sql.quoteCatalogIdentifier("MYSQL", db));
        try{
            ClusterHarness.sql("mysql","CREATE TABLE "+items+" (id INT PRIMARY KEY,document JSON,twice INT GENERATED ALWAYS AS(id*2) STORED,u BIGINT UNSIGNED,amount DECIMAL(65,30),payload BLOB,moment DATETIME(6),UNIQUE KEY uq_u(u),KEY ix_twice(twice)) ENGINE=InnoDB");
            ClusterHarness.sql("mysql","INSERT INTO "+items+" (id,document,u,amount,payload,moment) VALUES (1,'{\"large\":18446744073709551615}',18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,UNHEX('000180FF'),'1000-01-01 00:00:00.000001')");
            ClusterHarness.sql("mysql","CREATE TABLE "+duplicates+" (label VARCHAR(100)) ENGINE=InnoDB");ClusterHarness.sql("mysql","INSERT INTO "+duplicates+" VALUES ('same'),('same')");config.prepareLocalDirectory();
            try(JdbcJournal journal=new JdbcJournal(config.journalSettings())){
                start();await(()->count("items","id=1 AND twice=2 AND u=18446744073709551615 AND hex(payload)='000180FF'")==1&&count("duplicates","1")==2);await(()->((Number)journal.status().get("snapshotBytes")).longValue()==0);
                try(ClickHouseHttpClient c=client()){assertEquals(2,c.query("SELECT count() FROM system.data_skipping_indices WHERE database=\'"+ch.metadataSchema+"\'").path("data").get(0).get(0).asInt());}
                Map<String,Object> checked=PipelineEngine.check(config);assertNotNull(checked.get("clickhouseIndexPlans"));assertTrue(Codec.encode(checked).contains("CREATE_NON_UNIQUE_SKIPPING"));
                ClusterHarness.sql("mysql","UPDATE "+items+" SET id=2,u=42 WHERE id=1");ClusterHarness.sql("mysql","DELETE FROM "+duplicates+" LIMIT 1");await(()->count("items","id=2 AND twice=4")==1&&count("items","id=1")==0&&count("duplicates","1")==1);assertEquals(0,count("items","u=18446744073709551615"));assertEquals(1,count("items","u=42"));await(()->ack(journal,"clickhouse")==last(journal)&&ack(journal,"postgres")==last(journal));
                Path markers=Paths.get(System.getenv("RIVOMESH_CLICKHOUSE_RESTART_DIR"));Files.write(markers.resolve("stop.request"),new byte[]{1});await(()->Files.exists(markers.resolve("stop.done")));ClusterHarness.sql("mysql","INSERT INTO "+items+" (id,document) VALUES (3,'null')");await(()->pgCount("id=3")==1);await(()->journal.subscriptions().stream().anyMatch(s->s.id.equals("clickhouse")&&s.state.equals("RUNNING")&&s.errorCode!=null));assertTrue(ack(journal,"clickhouse")<last(journal));Files.write(markers.resolve("start.request"),new byte[]{1});await(()->Files.exists(markers.resolve("start.done")));await(()->count("items","id=3")==1);await(()->ack(journal,"clickhouse")==last(journal));
                kill();ClusterHarness.sql("mysql","INSERT INTO "+items+" (id,document) VALUES (4,NULL)");start();await(()->count("items","id=4")==1&&count("duplicates","1")==1);await(()->ack(journal,"clickhouse")==last(journal)&&ack(journal,"postgres")==last(journal));
                String physical,indexName;try(ClickHouseHttpClient c=client()){com.fasterxml.jackson.databind.JsonNode index=c.query("SELECT table,name FROM system.data_skipping_indices WHERE database='"+ch.metadataSchema+"' AND expr='u'").path("data");assertEquals(1,index.size());physical=index.get(0).get(0).asText();indexName=index.get(0).get(1).asText();c.execute("ALTER TABLE "+ClickHouseMaterializer.q(ch.metadataSchema)+"."+ClickHouseMaterializer.q(physical)+" DROP INDEX "+ClickHouseMaterializer.q(indexName));}ClusterHarness.sql("mysql","INSERT INTO "+items+" (id,document) VALUES (5,'{}')");
                await(()->journal.subscriptions().stream().anyMatch(s->s.id.equals("clickhouse")&&s.state.equals("PAUSED")&&"CLICKHOUSE_TABLE_DEFINITION_CHANGED".equals(s.errorCode)));await(()->pgCount("id=5")==1&&ack(journal,"postgres")==last(journal));long error=journal.subscriptions().stream().filter(s->s.id.equals("clickhouse")).findFirst().get().errorGeneration;
                try(ClickHouseHttpClient c=client()){c.execute("ALTER TABLE "+ClickHouseMaterializer.q(ch.metadataSchema)+"."+ClickHouseMaterializer.q(physical)+" ADD INDEX "+ClickHouseMaterializer.q(indexName)+" u TYPE minmax GRANULARITY 1");}journal.resume("clickhouse",error);await(()->count("items","id=5")==1&&ack(journal,"clickhouse")==last(journal));
                try(ClickHouseHttpClient client=client()){client.execute("DROP VIEW "+ClickHouseMaterializer.q(ch.mappings.get(db))+".items SYNC");}ClusterHarness.sql("mysql","INSERT INTO "+items+" (id,document) VALUES (6,'{}')");await(()->journal.subscriptions().stream().anyMatch(s->s.id.equals("clickhouse")&&s.state.equals("PAUSED")));await(()->pgCount("id=6")==1&&ack(journal,"postgres")==last(journal));assertTrue(ack(journal,"clickhouse")<last(journal));
                Map<String,Object> paused=PipelineControls.pause(config);@SuppressWarnings("unchecked")Map<String,String> fences=(Map<String,String>)paused.get("targetFences");assertEquals("UNCONFIRMED_IN_FLIGHT_MATERIALIZATION",fences.get("clickhouse"));assertEquals("FENCED",fences.get("postgres"));
                long latestError=journal.subscriptions().stream().filter(sub->sub.id.equals("clickhouse")).findFirst().orElseThrow().errorGeneration;
                long lastConfirmed=ack(journal,"clickhouse");
                ReviewResult partial=review(latestError);
                assertNotEquals(0,partial.code());assertTrue(partial.output().contains("CLICKHOUSE_RECOVERY_PUBLICATION_UNCERTAIN"),partial.output());
                assertEquals(lastConfirmed,ack(journal,"clickhouse"));assertEquals(last(journal),ack(journal,"postgres"));
            }
        }finally{kill();ClusterHarness.sql("mysql","DROP DATABASE IF EXISTS "+Sql.quoteCatalogIdentifier("MYSQL", db));}
    }

    @Test void routedViewsKeepSourceIdentityAndResumeAcrossDatabases()throws Exception{
        String db=configureTargets();
        var ch=config.targets.getFirst();
        String orders=db+"_orders",returns=db+"_returns",unused=ch.mappings.get(db);
        ch.explicitTablesOnly=true;
        ch.tableRoutes=List.of(
                new TableRouting.Rule(db,"items",orders,"sales_history"),
                new TableRouting.Rule(db,"returns",returns,"refund_history"));
        config.validate();
        String source=Sql.quoteCatalogIdentifier("MYSQL", db);
        ClusterHarness.sql("mysql","CREATE DATABASE "+source);
        try{
            for(String table:List.of("items","returns","private_orders"))
                ClusterHarness.sql("mysql","CREATE TABLE "+source+"."+table+" (id INT PRIMARY KEY,amount INT NOT NULL)");
            ClusterHarness.sql("mysql","INSERT INTO "+source+".items VALUES (1,100)");
            ClusterHarness.sql("mysql","INSERT INTO "+source+".returns VALUES (1,25)");
            ClusterHarness.sql("mysql","INSERT INTO "+source+".private_orders VALUES (1,20)");
            var preview=Codec.encode(PipelineEngine.check(config));
            assertTrue(preview.contains("sales_history")&&preview.contains("refund_history"));
            config.prepareLocalDirectory();
            try(var journal=new JdbcJournal(config.journalSettings())){
                start(System.getProperty("sync.test.previous.jar", System.getProperty("sync.test.jar")));
                await(()->materializedAmount(orders,"sales_history")==100&&materializedAmount(returns,"refund_history")==25);
                try(var client=client()){
                    int views=client.query("SELECT count() FROM system.tables WHERE database IN ('"+orders+"','"+returns+"','"+unused
                            +"') AND name IN ('items','returns','private_orders')").path("data").get(0).get(0).asInt();
                    assertEquals(0,views);
                    assertEquals(1,client.query("SELECT count() FROM system.tables WHERE database='"+orders
                            +"' AND name='sales_history' AND engine='View'").path("data").get(0).get(0).asInt());
                }
                try(var connection=ClusterHarness.mysql("mysql");var sql=connection.createStatement()){
                    connection.setAutoCommit(false);
                    sql.execute("UPDATE "+source+".items SET amount=123 WHERE id=1");
                    sql.execute("UPDATE "+source+".returns SET amount=45 WHERE id=1");
                    connection.commit();
                }
                await(()->materializedAmount(orders,"sales_history")==123&&materializedAmount(returns,"refund_history")==45
                        &&ack(journal,ch.id)==1);
                String generation = (String) journal.status().get("generation");
                String nativeView = materializedViewIdentity(orders, "sales_history");
                kill();
                ClusterHarness.sql("mysql","UPDATE "+source+".items SET amount=156 WHERE id=1");
                start();
                await(()->materializedAmount(orders,"sales_history")==156&&materializedAmount(returns,"refund_history")==45
                        &&ack(journal,ch.id)==2&&ack(journal,"postgres")==2);
                assertEquals(2,last(journal));
                assertEquals(generation, journal.status().get("generation"));
                assertEquals(nativeView, materializedViewIdentity(orders, "sales_history"));
            }
        }finally{kill();ClusterHarness.sql("mysql","DROP DATABASE IF EXISTS "+source);}
    }

    private String materializedViewIdentity(String database, String table) throws Exception {
        try (var client = client()) {
            var rows = client.query("SELECT toString(uuid) FROM system.tables WHERE database='" + database
                    + "' AND name='" + table + "' AND engine='View'").path("data");
            assertEquals(1, rows.size());
            String identity = rows.get(0).get(0).asText();
            assertFalse(identity.isBlank());
            return identity;
        }
    }

    private long materializedAmount(String database,String table)throws Exception{
        try(var client=client()){
            return client.query("SELECT sum(amount) FROM "+ClickHouseMaterializer.q(database)+"."+ClickHouseMaterializer.q(table))
                    .path("data").get(0).get(0).asLong();
        }
    }

    private record ReviewResult(int code,String output){}
    private ReviewResult review(long errorGeneration)throws Exception{
        Path output=directory.resolve("review-"+UUID.randomUUID()+".log");
        Path diagnostics=directory.resolve("review-errors-"+UUID.randomUUID()+".log");
        Process process=new ProcessBuilder(System.getProperty("java.home")+"/bin/java","-Xmx128m","-jar",System.getProperty("sync.test.jar"),
                "review-clickhouse-recovery",directory.resolve("task.yml").toString(),"clickhouse",Long.toString(errorGeneration))
                .redirectError(diagnostics.toFile()).redirectOutput(output.toFile()).start();
        try{
            assertTrue(process.waitFor(40,TimeUnit.SECONDS));
            int code=process.exitValue();
            return new ReviewResult(code,code==0?Files.readString(output):Files.readString(diagnostics));
        }finally{if(process.isAlive())process.destroyForcibly();}
    }
    @Test void readOnlyRecoveryVerifiesNativePredecessorAndNeverAdvancesEitherTarget()throws Exception{
        String db=configureTargets();PipelineConfig.Target ch=config.targets.get(0);
        ((com.fasterxml.jackson.databind.node.ObjectNode) ch.legacyAnalyticalGroup("clickhouse")).put("maxMessageBytes", 8192);config.validate();
        String items=Sql.quoteCatalogIdentifier("MYSQL", db)+".items";
        ClusterHarness.sql("mysql","CREATE DATABASE "+Sql.quoteCatalogIdentifier("MYSQL", db));
        try{
            ClusterHarness.sql("mysql","CREATE TABLE "+items+" (id INT PRIMARY KEY,payload BLOB) ENGINE=InnoDB");
            ClusterHarness.sql("mysql","INSERT INTO "+items+" VALUES (1,'snapshot')");config.prepareLocalDirectory();
            try(JdbcJournal journal=new JdbcJournal(config.journalSettings())){
                start();await(()->count("items","id=1")==1&&pgCount("id=1")==1);
                ClusterHarness.sql("mysql","INSERT INTO "+items+" VALUES (2,'confirmed')");
                await(()->ack(journal,"clickhouse")>0&&ack(journal,"clickhouse")==last(journal)&&ack(journal,"postgres")==last(journal));
                long previous=ack(journal,"clickhouse");
                ClusterHarness.sql("mysql","INSERT INTO "+items+" VALUES (3,REPEAT('x',16000))");
                await(()->journal.subscriptions().stream().anyMatch(sub->sub.id.equals("clickhouse")&&sub.state.equals("PAUSED")
                        &&"MESSAGE_TOO_LARGE".equals(sub.errorCode)));
                await(()->pgCount("id=3")==1&&ack(journal,"postgres")==last(journal));
                long error=journal.subscriptions().stream().filter(sub->sub.id.equals("clickhouse")).findFirst().orElseThrow().errorGeneration;
                assertEquals("CLICKHOUSE_RECOVERY_REQUIRES_PIPELINE_PAUSED",assertThrows(IllegalStateException.class,
                        ()->TargetRecoveryCompatibility.receiptReview("review-clickhouse-recovery")
                                .inspectReceipt(config,"clickhouse",error)).getMessage());
                PipelineControls.pause(config);

                String root=ClickHouseMaterializer.q(ch.metadataSchema)+"."+ClickHouseMaterializer.q("rm_ch_"+Codec.sha256(config.pipelineId+":"+ch.id));
                JdbcPublicationStore publication=new JdbcPublicationStore(journal,ch.id,null);
                String progress=publication.progress();
                long receiptRows;
                try(ClickHouseHttpClient client=client()){
                    receiptRows=client.query("SELECT count() FROM "+root).path("data").get(0).get(0).asLong();
                }
                ReviewResult observed=review(error);
                assertEquals(0,observed.code(),observed.output());
                var proof=Codec.JSON.readTree(observed.output());
                assertEquals("PRECEDING_RECEIPT_VERIFIED",proof.path("status").asText());
                assertEquals(Long.toString(previous),proof.path("acknowledgedSequence").asText());
                assertEquals(Long.toString(previous+1),proof.path("failedSequence").asText());
                assertEquals(Codec.sha256(progress),proof.path("nativeReceiptSha256").asText());
                assertEquals(progress,publication.progress());assertEquals(previous,publication.checkpoint().sequence);
                assertEquals(previous,ack(journal,"clickhouse"));assertEquals(previous+1,ack(journal,"postgres"));
                assertEquals(0,count("items","id=3"));

                String receiptId=new String(Base64.getUrlDecoder().decode(progress.split(":",-1)[1]),StandardCharsets.UTF_8);
                assertTrue(receiptId.matches("[A-Za-z0-9_./-]+"));
                try(ClickHouseHttpClient client=client()){
                    assertEquals(receiptRows,client.query("SELECT count() FROM "+root).path("data").get(0).get(0).asLong());
                    client.execute("ALTER TABLE "+root+" UPDATE hash=toFixedString(repeat('0',64),64) WHERE kind='RECEIPT' AND id='"
                            +receiptId+"' SETTINGS mutations_sync=2");
                }
                ReviewResult corrupt=review(error);
                assertNotEquals(0,corrupt.code());assertTrue(corrupt.output().contains("CLICKHOUSE_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED"),corrupt.output());
                assertEquals(progress,publication.progress());assertEquals(previous,ack(journal,"clickhouse"));
                assertEquals(previous+1,ack(journal,"postgres"));assertEquals(1,pgCount("id=3"));
            }
        }finally{kill();ClusterHarness.sql("mysql","DROP DATABASE IF EXISTS "+Sql.quoteCatalogIdentifier("MYSQL", db));}
    }
}
