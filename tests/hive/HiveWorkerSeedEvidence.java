package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Compares the Worker MySQL journal cut with the native Hive receipt and visible rows. */
public final class HiveWorkerSeedEvidence {
    public static void main(String[] args) throws Exception {
        var config=PipelineConfig.load(Path.of(args[0]));
        var target=config.targets.getFirst();
        if(args[1].equals("verify-fixture")){
            var seed=Codec.decode(Codec.encode(target.legacyAnalyticalGroup("hive").get("hdfsBaseline")), HiveMaterializer.HdfsBaseline.class);
            require(config.pipelineId.equals("hive-hdfs-live")&&config.source.host.equals("127.0.0.1")
                    &&("127.0.0.1:"+config.source.port).equals(args[2])&&"source_live".equals(config.source.database),
                    "Wrong isolated source configuration");
            require(target.url.startsWith("jdbc:hive2://"+args[3]+"/")
                    &&seed.webHdfsOrigin().equals("https://"+args[4])
                    &&seed.location().equals("hdfs://127.0.0.1:9000/rivomesh/seed/.snapshot/approved/rows")
                    &&seed.database().equals("seed_model")&&seed.table().equals("frozen_live"),
                    "Wrong isolated target configuration");
            try {
                config.existingJournalSettings();
                throw new AssertionError("Fixture journal must be fresh");
            } catch(IllegalStateException absent) {
                require("JOURNAL_NOT_INITIALIZED".equals(absent.getMessage()),"Unexpected journal error");
            }
            return;
        }
        int minimumAcknowledged=Integer.parseInt(args[1]);
        try(var journal=new JdbcJournal(config.existingJournalSettings());
            var sql=new HiveSqlClient(target.url,target.username,target.password,90,4194304,16777216)){
            var status=journal.status();
            var subscription=journal.subscriptions().getFirst();
            var table=journal.schemas().getFirst();
            var snapshot=journal.snapshot("source",table.id);
            String root=HiveRows.q(target.metadataSchema)+"."+HiveRows.q("rm_hive_"+Codec.sha256(config.pipelineId+":"+target.id).substring(0,48));
            var receipts=sql.query("SELECT DISTINCT kind,hash,payload FROM "+root+" WHERE kind IN ('HDFS_BASELINE','HDFS_VISIBLE')");
            require(receipts.size()==2,"Both native seal receipts required");
            var capture=receipts.stream().filter(row->"HDFS_BASELINE".equals(row.get("kind"))).findFirst().orElseThrow();
            var visible=receipts.stream().filter(row->"HDFS_VISIBLE".equals(row.get("kind"))).findFirst().orElseThrow();
            require(capture.get("hash").equals(visible.get("hash"))&&capture.get("payload").equals(visible.get("payload")),"Native seal divergence");
            var seal=Codec.decode(capture.get("payload"),HiveExistingBaseline.Seal.class);
            require(seal.cut().equals(HiveExistingBaseline.cut(table,snapshot)),"Native seal did not retain original MySQL cut");
            String positionHash=Codec.sha256(Codec.encode(journal.captured()));
            require("RUNNING".equals(subscription.state)&&subscription.acknowledged>=minimumAcknowledged,"Subscriber has not caught up");
            var route=target.routing().resolve(table);
            var rows=sql.query("SELECT CAST(id AS STRING) AS rowid,CAST(balance AS STRING) AS balance,note FROM "
                    +HiveRows.q(route.namespace())+"."+HiveRows.q(route.table())+" ORDER BY id");
            List<String> actual=rows.stream().map(row->row.get("rowid")+"|"+row.get("balance")+"|"+row.get("note")).toList();
            var expected=List.of(args).subList(2,args.length);
            require(expected.equals(actual),"Unexpected native rows");
            System.out.println(Codec.encode(Map.of("generation",status.get("generation"),"acknowledged",subscription.acknowledged,
                    "snapshotId",snapshot.snapshotId,"retainedSourcePayload",snapshot.retained,
                    "nativeSnapshotId",seal.identity().id(),"nativeSealHash",capture.get("hash"),
                    "snapshotSourcePositionHash",seal.cut().positionSha256(),"currentSourcePositionHash",positionHash,
                    "rows",actual)));
        }
    }

    private static void require(boolean condition,String message) {
        if(!condition)throw new AssertionError(message);
    }
}
