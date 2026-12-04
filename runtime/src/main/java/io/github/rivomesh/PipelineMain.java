package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.util.*;
import io.github.rivomesh.validation.ValidationStore;

/** Dispatch pipeline CLI commands. */
final class PipelineMain {
    private PipelineMain(){}
    static void execute(String[] args)throws Exception{
        if("review-add-target".equals(args[0])){
            reviewTargetAddition(args);
            return;
        }
        if("review-rabbit-offline-origin".equals(args[0])){
            boolean describe=args.length==6&&"--describe".equals(args[5]);
            if(args.length!=5&&!describe)
                throw new IllegalArgumentException("RABBIT_OFFLINE_REVIEW_USAGE: review-rabbit-offline-origin candidate.yml targetId generation nonce [--describe]");
            var candidate=PipelineConfig.load(Paths.get(args[1]));
            Object result=describe?RabbitOfflineOriginReview.expected(candidate.pipelineId,args[2],args[3],args[4])
                    :RabbitOfflineOriginReview.review(candidate,args[2],args[3],args[4],
                            System.getenv("RIVOMESH_RABBIT_REVIEW_USERNAME"),System.getenv("RIVOMESH_RABBIT_REVIEW_PASSWORD"));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
            return;
        }
        var path=Paths.get(args[1]).toAbsolutePath().normalize();
        String ownership=args.length==2&&"run".equals(args[0])?System.getenv(KafkaPhysicalReceipt.GRANT_ENV):null;
        PipelineConfig config;
        if(ownership==null)config=PipelineConfig.load(path);
        else{
            byte[] projected=Files.readAllBytes(path);
            config=PipelineConfig.parse(new String(projected,StandardCharsets.UTF_8),path.getParent());
            config.kafkaPhysicalGrant=KafkaPhysicalReceipt.Grant.open(ownership,config.pipelineId,projected);
        }
        if(args.length==2&&args[0].equals("run")){
            if (config.journal.replicateLocalJournal) throw new IllegalArgumentException("DATA_REPLICA_RUNTIME_REQUIRED");
            try(PipelineEngine engine=new PipelineEngine(config)){
                runWithGracefulShutdown(engine::run, engine::requestStop);
            }
        }else if(args.length==2&&args[0].equals("check")){
            var result = PipelineEngine.check(config);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
            if (result.containsKey("gaussDistributionReview"))
                throw new IllegalStateException(GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED);
        }
        else if(args[0].equals("add-prepared-rabbit-target")){
            if(args.length!=6||!"--broker-tools".equals(args[3])||!"--confirm-offline".equals(args[5]))
                throw new IllegalArgumentException("RABBIT_OFFLINE_APPEND_USAGE: add-prepared-rabbit-target original.yml candidate.yml --broker-tools /path --confirm-offline");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PostgresTargetAddition.applyPreparedRabbit(config,candidate,Paths.get(args[4]))));
        }
        else if(args[0].equals("add-target")){
            if(args.length!=4||!"--confirm-offline".equals(args[3]))
                throw new IllegalArgumentException("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PostgresTargetAddition.apply(config,candidate)));
        }
        else if(args[0].equals("prepare-dm-target-layout")){
            if(args.length!=5||!args[3].equals("--export-plan"))throw new IllegalArgumentException("DM_TARGET_MIGRATION_PLAN_USAGE");
            System.out.println(Codec.encode(DmTargetLayoutExecution.export(config,args[2],Paths.get(args[4]))));
        }
        else if(args[0].equals("apply-dm-target-layout")){
            if(args.length!=8||!args[3].equals("--plan")||!args[5].equals("--expect-plan-sha256")
                    ||!args[7].equals("--confirm-offline-exclusive-writers"))throw new IllegalArgumentException("DM_TARGET_MIGRATION_APPLY_USAGE");
            System.out.println(Codec.encode(DmTargetLayoutExecution.apply(config,args[2],
                    Paths.get(args[4]),args[6],true)));
        }
        else if(args[0].equals("migrate-postgres-route")){
            if(args.length!=4||!"--confirm-offline".equals(args[3]))
                throw new IllegalArgumentException("ROUTE_CUTOVER_CONFIRM_OFFLINE_REQUIRED");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PostgresRouteCutover.apply(config,candidate)));
        }
        else if(args[0].equals("review-postgres-hash-key")){
            boolean sequential=args.length==11&&"--previous-operation".equals(args[9]);
            if((args.length!=9&&!sequential)||!"--maintenance-url".equals(args[3])||!"--operation".equals(args[5])
                    ||!"--export-plan".equals(args[7]))throw new IllegalArgumentException("POSTGRES_REKEY_REVIEW_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var reviewed=PostgresHashRekeyMaintenance.review(config,candidate,args[4],args[6],sequential?args[10]:null,Paths.get(args[8]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(reviewed));
        }
        else if(args[0].equals("apply-postgres-hash-key")){
            boolean abort=args.length==11&&"--abort".equals(args[10]);
            if((args.length!=10&&!abort)||!"--maintenance-url".equals(args[3])||!"--plan".equals(args[5])
                    ||!"--expect-plan-sha256".equals(args[7])||!"--confirm-offline-exclusive-database".equals(args[9]))
                throw new IllegalArgumentException("POSTGRES_REKEY_APPLY_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var result=PostgresHashRekeyMaintenance.apply(config,candidate,args[4],Paths.get(args[6]),args[8],abort);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("review-postgres-staged-reshape")){
            boolean sequential=args.length==9&&"--previous-operation".equals(args[7]);
            if((args.length!=7&&!sequential)||!"--operation".equals(args[3])||!"--export-plan".equals(args[5]))
                throw new IllegalArgumentException("POSTGRES_STAGED_RESHAPE_REVIEW_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var reviewed=PostgresStagedHashReshape.review(config,candidate,args[4],sequential?args[8]:null,Paths.get(args[6]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(reviewed));
        }
        else if(args[0].equals("apply-postgres-staged-reshape")){
            boolean abort=args.length==9&&"--abort".equals(args[8]);
            if((args.length!=8&&!abort)||!"--plan".equals(args[3])||!"--expect-plan-sha256".equals(args[5])
                    ||!"--confirm-offline-exclusive-database".equals(args[7]))
                throw new IllegalArgumentException("POSTGRES_STAGED_RESHAPE_APPLY_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var result=PostgresStagedHashReshape.apply(config,candidate,Paths.get(args[4]),args[6],abort);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("review-postgres-cross-database-route")){
            boolean export=args.length==5&&"--export-plan".equals(args[3]);
            boolean verify=args.length==7&&"--verify-plan".equals(args[3])&&"--expect-plan-sha256".equals(args[5]);
            if(args.length!=3&&!export&&!verify)throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_REVIEW_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            Object result;
            if(export)result=PostgresCrossDatabaseRoutePlan.export(config,candidate,Paths.get(args[4]));
            else if(verify)result=PostgresCrossDatabaseRoutePlan.verify(config,candidate,Paths.get(args[4]),args[6]);
            else result=PostgresCrossDatabaseRoutePreflight.review(config,candidate);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("apply-postgres-cross-database-route")){
            boolean abort=args.length==11&&"--abort".equals(args[10]);
            if((args.length!=10&&!abort)||!"--plan".equals(args[3])||!"--expect-plan-sha256".equals(args[5])
                    ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-writers".equals(args[9]))
                throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_EXECUTION_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var result=PostgresCrossDatabaseRouteExecution.execute(config,candidate,Paths.get(args[4]),args[6],Paths.get(args[8]),true,abort);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("review-postgres-bucket-exchange")){
            if(args.length!=3)throw new IllegalArgumentException("BUCKET_EXCHANGE_REVIEW_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PostgresBucketExchange.review(config,candidate)));
        }
        else if(args[0].equals("apply-postgres-bucket-exchange")){
            boolean abort=args.length==11&&"--abort".equals(args[10]);
            if((args.length!=10&&!abort)||!"--review-sha256".equals(args[3])||!"--operation".equals(args[5])
                    ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-readers-writers".equals(args[9]))
                throw new IllegalArgumentException("BUCKET_EXCHANGE_APPLY_ARGS_INVALID");
            var operation=UUID.fromString(args[6]);
            if(!operation.toString().equals(args[6]))throw new IllegalArgumentException("BUCKET_EXCHANGE_APPLY_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var result=PostgresBucketExchange.execute(config,candidate,Paths.get(args[8]),operation,args[4],true,abort);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("review-postgres-bucket-expansion")){
            if(args.length!=3)throw new IllegalArgumentException("BUCKET_EXPANSION_REVIEW_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PostgresBucketExpansion.review(config,candidate)));
        }
        else if(args[0].equals("apply-postgres-bucket-expansion")){
            boolean abort=args.length==11&&"--abort".equals(args[10]);
            if((args.length!=10&&!abort)||!"--review-sha256".equals(args[3])||!"--operation".equals(args[5])
                    ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-readers-writers".equals(args[9]))
                throw new IllegalArgumentException("BUCKET_EXPANSION_APPLY_ARGS_INVALID");
            var operation=UUID.fromString(args[6]);
            if(!operation.toString().equals(args[6]))throw new IllegalArgumentException("BUCKET_EXPANSION_APPLY_ARGS_INVALID");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            var result=PostgresBucketExpansion.execute(config,candidate,Paths.get(args[8]),operation,args[4],true,abort);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args.length==3&&args[0].equals("migrate-local-journal"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    LocalJournalNamespaceMigration.copy(config,PipelineConfig.load(Paths.get(args[2])))));
        else if(args[0].equals("migrate-mysql-journal")) {
            if (args.length < 3 || !args[2].equals("--confirm-offline"))
                throw new IllegalArgumentException("MYSQL_JOURNAL_MIGRATION_CONFIRM_OFFLINE_REQUIRED");
            boolean shared = args.length > 3 && args[3].equals("--shared-schema");
            int rollback = shared ? 4 : 3;
            if (args.length != rollback && (args.length != rollback + 2 || !args[rollback].equals("--rollback")))
                throw new IllegalArgumentException("MYSQL_JOURNAL_MIGRATION_ARGS_INVALID");
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    MysqlJournalObjectMigration.migrate(config, args.length == rollback ? null : args[rollback + 1], shared)));
        }
        else if (args[0].equals("plan-clickhouse-backup-baseline")) {
            if (args.length != 6) throw new IllegalArgumentException("CLICKHOUSE_WRITABLE_BACKUP_SEED_PLAN_USAGE");
            System.out.println(Codec.encode(ClickHouseBackupBaselinePreparation.plan(clickHouseBackupSettings(config, args[2]), args[3], args[4],
                    Paths.get(args[5]), System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_USER"),
                    System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD"))));
        }
        else if (args[0].equals("prepare-clickhouse-backup-baseline")) {
            if (args.length != 6 || !"--expect-plan-sha256".equals(args[4]))
                throw new IllegalArgumentException("CLICKHOUSE_WRITABLE_BACKUP_SEED_PREPARE_USAGE");
            System.out.println(Codec.encode(ClickHouseBackupBaselinePreparation.prepare(clickHouseBackupSettings(config, args[2]), Paths.get(args[3]),
                    args[5], System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_USER"),
                    System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD"))));
        }
        else if (args[0].equals("review-clickhouse-data-layout")) {
            if (args.length < 4 || !args[3].equals("--confirm-offline"))
                throw new IllegalArgumentException("CLICKHOUSE_DATA_LAYOUT_REVIEW_CONFIRM_OFFLINE_REQUIRED");
            Object review;
            if (args.length == 4) {
                review = AnalyticalReceiptMigration.reviewClickHouseData(config, args[2]);
            } else if (args.length == 5 && "--draft-recovery-intent".equals(args[4])) {
                review = AnalyticalReceiptMigration.draftClickHouseRecovery(config, args[2]);
            } else if (args.length == 6 && "--recovery-intent".equals(args[4])) {
                var intent = ClickHouseDataLayoutRecovery.readIntent(Paths.get(args[5]));
                review = AnalyticalReceiptMigration.reviewClickHouseRecovery(config, args[2], intent);
            } else if (args.length == 9 && "--seal-recovery-intent".equals(args[4])
                    && "--expect-intent-sha256".equals(args[7])) {
                var intent = ClickHouseDataLayoutRecovery.readIntent(Paths.get(args[5]));
                review = AnalyticalReceiptMigration.sealClickHouseRecovery(config, args[2], intent, args[8], Paths.get(args[6]));
            } else if (args.length == 8 && Set.of("--reserve-recovery-maintenance", "--release-recovery-maintenance").contains(args[4])
                    && "--expect-intent-sha256".equals(args[6])) {
                review = AnalyticalReceiptMigration.updateClickHouseRecoveryMaintenance(config, args[2], Paths.get(args[5]),
                        args[7], "--reserve-recovery-maintenance".equals(args[4]));
            } else if (args.length == 7 && "--observe-recovery-quiescence".equals(args[4])
                    && "--confirm-exclusive-standalone".equals(args[6])) {
                review = AnalyticalReceiptMigration.observeClickHouseRecoveryQuiescence(config, args[2], Paths.get(args[5]),
                        System.getenv("RIVOMESH_CLICKHOUSE_OBSERVER_USER"), System.getenv("RIVOMESH_CLICKHOUSE_OBSERVER_PASSWORD"));
            } else {
                throw new IllegalArgumentException("CLICKHOUSE_DATA_LAYOUT_REVIEW_ARGS_INVALID");
            }
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(review));
        }
        else if (args[0].equals("migrate-clickhouse-receipts") || args[0].equals("migrate-doris-receipts")
                || args[0].equals("migrate-hive-receipts")) {
            TargetProduct product = switch (args[0]) {
                case "migrate-doris-receipts" -> TargetProduct.DORIS;
                case "migrate-hive-receipts" -> TargetProduct.HIVE;
                default -> TargetProduct.CLICKHOUSE;
            };
            String prefix = product.name() + "_RECEIPT_MIGRATION";
            if (args.length < 4 || !args[3].equals("--confirm-offline"))
                throw new IllegalArgumentException(prefix + "_CONFIRM_OFFLINE_REQUIRED");
            if (args.length != 4 && (args.length != 6 || !args[4].equals("--rollback")))
                throw new IllegalArgumentException(prefix + "_ARGS_INVALID");
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    AnalyticalReceiptMigration.migrate(config, args[2], product, args.length == 6 ? args[5] : null)));
        }
        else if(args[0].equals("migrate-postgres-target") || args[0].equals("migrate-postgres-ownership")
                || args[0].equals("migrate-mysql-target") || args[0].equals("migrate-sqlserver-target")
                || args[0].equals("migrate-oracle-target")) {
            boolean ownershipMigration = args[0].equals("migrate-postgres-ownership");
            String errorPrefix = switch (args[0]) {
                case "migrate-mysql-target" -> "MYSQL_TARGET_MIGRATION";
                case "migrate-sqlserver-target" -> "SQLSERVER_TARGET_MIGRATION";
                case "migrate-oracle-target" -> "ORACLE_TARGET_MIGRATION";
                default -> "POSTGRES_TARGET_MIGRATION";
            };
            int confirmation = ownershipMigration ? 4 : 3;
            if (args.length <= confirmation || !args[confirmation].equals("--confirm-offline"))
                throw new IllegalArgumentException(errorPrefix + "_CONFIRM_OFFLINE_REQUIRED");
            var peers = new ArrayList<TargetMigrationJournals.Subscription>();
            String rollback = null;
            for (int i = confirmation + 1; i < args.length;) {
                if ("--peer".equals(args[i]) && i + 2 < args.length) {
                    peers.add(new TargetMigrationJournals.Subscription(PipelineConfig.load(Paths.get(args[i + 1])), args[i + 2]));
                    i += 3;
                } else if ("--rollback".equals(args[i]) && rollback == null && i + 1 < args.length) {
                    rollback = args[i + 1];
                    i += 2;
                } else {
                    throw new IllegalArgumentException(errorPrefix + "_ARGS_INVALID");
                }
            }
            Object result = switch (args[0]) {
                case "migrate-mysql-target" -> MysqlTargetObjectMigration.migrate(config, args[2], rollback, peers);
                case "migrate-sqlserver-target" -> SqlServerTargetObjectMigration.migrate(config, args[2], rollback, peers);
                case "migrate-oracle-target" -> OracleTargetObjectMigration.migrate(config, args[2], rollback, peers);
                case "migrate-postgres-ownership" -> PostgresTargetObjectMigration.migrateOwnership(config, args[2], args[3], rollback, peers);
                default -> PostgresTargetObjectMigration.migrate(config, args[2], rollback, peers);
            };
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if(args[0].equals("migrate-postgres-journal")) {
            if (args.length < 3 || !args[2].equals("--confirm-offline"))
                throw new IllegalArgumentException("POSTGRES_JOURNAL_MIGRATION_CONFIRM_OFFLINE_REQUIRED");
            boolean shared = args.length > 3 && args[3].equals("--shared-schema");
            int rollback = shared ? 4 : 3;
            if (args.length != rollback && (args.length != rollback + 2 || !args[rollback].equals("--rollback")))
                throw new IllegalArgumentException("POSTGRES_JOURNAL_MIGRATION_ARGS_INVALID");
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PostgresJournalObjectMigration.migrate(config, args.length == rollback ? null : args[rollback + 1], shared)));
        }
        else if(args.length==2&&args[0].equals("init-writer"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(JournalWriterAssignment.initialize(
                    config,generation->PipelineSources.open(config,generation))));
        else if(args.length==5&&args[0].equals("transfer-writer"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(JournalWriterAssignment.transfer(
                    config,args[2],args[3],Long.parseLong(args[4]),generation->PipelineSources.open(config,generation))));
        else if(args[0].equals("review-source")&&(args.length==2||args.length==3&&args[2].equals("--verify-contents")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(CaptureRecoveryReview.inspect(config,args.length==3,null)));
        else if(args.length==4&&args[0].equals("review-source")&&args[2].equals("--retain-contents"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(CaptureRecoveryReview.inspect(config,true,Paths.get(args[3]))));
        else if(args.length==4&&args[0].equals("plan-mysql-ddl"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    ("--binlog".equals(args[2])?JdbcMysqlSchemaMigration.reviewNative(config,Long.parseLong(args[3]))
                            :JdbcMysqlSchemaMigration.review(config,Paths.get(args[2]),Long.parseLong(args[3])))));
        else if(args.length==6&&args[0].equals("apply-mysql-ddl"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    ("--binlog".equals(args[2])?JdbcMysqlSchemaMigration.applyNative(config,Long.parseLong(args[3]),args[4],args[5],()->{})
                            :JdbcMysqlSchemaMigration.apply(config,Paths.get(args[2]),Long.parseLong(args[3]),args[4],args[5]))));
        else if(args.length==3&&args[0].equals("plan-postgres-truncate"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PostgresTruncateRecovery.review(config,Long.parseLong(args[2]))));
        else if(args.length==5&&args[0].equals("approve-postgres-truncate"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PostgresTruncateRecovery.approve(config,Long.parseLong(args[2]),args[3],args[4])));
        else if(args.length==3&&args[0].equals("plan-gaussdb-ddl"))
            System.out.println(Codec.encode(JdbcGaussDdlReplay.review(config,Long.parseLong(args[2]))));
        else if(args.length==5&&args[0].equals("apply-gaussdb-ddl"))
            System.out.println(Codec.encode(JdbcGaussDdlReplay.apply(config,Long.parseLong(args[2]),args[3],args[4],()->{})));
        else if(args.length==3&&args[0].equals("plan-oracle-column"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    JdbcOracleColumnMigration.review(config,Long.parseLong(args[2]))));
        else if(args.length==5&&args[0].equals("apply-oracle-column"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    JdbcOracleColumnMigration.apply(config,Long.parseLong(args[2]),args[3],args[4],()->{})));
        else if(args.length==4&&args[0].equals("review-clickhouse-recovery"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(ClickHouseRecoveryReview.inspect(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==4&&(args[0].equals("review-destination-receipt")||args[0].equals("review-materialized-recovery")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(DestinationReceiptReview.inspect(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==4&&args[0].equals("plan-destination-gap"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    DestinationGapNotice.review(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==5&&args[0].equals("dispatch-destination-gap"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    DestinationGapNotice.dispatch(config,args[2],Long.parseLong(args[3]),args[4],()->{})));
        else if(args.length==4&&args[0].equals("review-kafka-recovery"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(KafkaRecoveryReview.inspect(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==2&&args[0].equals("pause"))System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineControls.pause(config)));
        else if(args.length==2&&args[0].equals("status"))try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){journal.verifyIdentity(config.fingerprint(),config.subscribers());System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(journal.status()));}
        else if(args.length==3&&args[0].equals("resume-pipeline"))try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){journal.verifyIdentity(config.fingerprint(),config.subscribers());journal.resumePipeline(Long.parseLong(args[2]),config.fingerprint());System.out.println("PIPELINE_RESUMED_ORIGINAL_POSITION");}
        else if(args.length==4&&args[0].equals("resume"))try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){journal.verifyIdentity(config.fingerprint(),config.subscribers());journal.resume(args[2],Long.parseLong(args[3]),config.fingerprint());System.out.println("SUBSCRIPTION_RESUMED_ORIGINAL_TRANSACTION");}
        else if(args.length==4&&(args[0].equals("validate-stage")||args[0].equals("validate-data"))){
            Set<String> targets=new TreeSet<>(Arrays.asList(args[3].split(",",-1)));if(targets.contains("")||targets.size()!=args[3].split(",",-1).length)throw new IllegalArgumentException("VALIDATION_TARGET_INVALID");
            String id=PipelineReconciliation.stage(config,targets,Paths.get(args[2]),new ValidationStore.Limits(),30000,3600000);
            System.out.println("VALIDATION_SOURCE_SEALED "+id);
            if(args[0].equals("validate-data"))System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineReconciliation.compare(config,Paths.get(args[2]),id,600000)));
        }
        else if(args.length==4&&args[0].equals("validate-compare"))System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineReconciliation.compare(config,Paths.get(args[2]),args[3],600000)));
        else if(args.length==4&&args[0].equals("validation-report"))try(ValidationStore store=ValidationStore.open(Paths.get(args[2]),args[3])){
            if(!config.fingerprint().equals(store.manifest().certificate.fingerprint))throw new IllegalArgumentException("VALIDATION_CONFIG_MISMATCH");System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(store.summary()));
        }
        else if(args.length==6&&args[0].equals("repair-plan")){
            Set<String> scope=new TreeSet<>(Arrays.asList(args[4].split(",",-1)));if(scope.contains("")||scope.size()!=args[4].split(",",-1).length)throw new IllegalArgumentException("REPAIR_PLAN_SCOPE_INVALID");
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineRepair.plan(config,Paths.get(args[2]),args[3],scope,args[5])));
        }
        else if(args.length==8&&args[0].equals("repair-execute"))System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineRepair.execute(config,Paths.get(args[2]),args[3],args[4],args[5],args[6],args[7])));
        else if(args.length==3&&args[0].equals("preview-adoption"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineAdoptionPreview.inspect(config,args[2])));
        else if(args[0].equals("plan-adoption")&&(args.length==3||args.length==5&&args[3].equals("--expect-sha256")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.inspect(config,args[2],args.length==5?args[4]:null)));
        else if(args.length==8&&args[0].equals("adopt-existing"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.execute(config,args[2],args[3],args[4],args[5],args[6],args[7].equals("--acknowledge-exclusive-freeze"))));
        else if(args.length==10&&args[0].equals("restore-adopted-unique"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.restoreUnique(config,args[2],new PostgresExistingAdoption.Approval(args[3],args[4],args[5],args[6]),
                            new PostgresAdoptedUnique.Approval(args[7],args[8]),args[9].equals("--acknowledge-exclusive-freeze"))));
        else if(args.length==11&&args[0].equals("prepare-target-writer"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.prepareWriter(config,args[2],new PostgresExistingAdoption.Approval(args[3],args[4],args[5],args[6]),
                            new PostgresWriterReadiness.Approval(args[7],args[8],args[9]),args[10].equals("--acknowledge-exclusive-freeze"))));
        else if(args.length==11&&(args[0].equals("activate-target-writer")||args[0].equals("failback-target-writer")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.transitionWriter(config,args[2],new PostgresExistingAdoption.Approval(args[3],args[4],args[5],args[6]),
                            args[7],new PostgresWriterHandoff.Approval(args[8],args[9]),args[10].equals("--acknowledge-exclusive-freeze"),
                            args[0].equals("failback-target-writer"))));
        else if(args.length==5&&args[0].equals("review-unique"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineConstraintReview.inspect(config,Paths.get(args[2]),args[3],args[4])));
        else if(args[0].equals("plan-unique-restore")&&(args.length==7||args.length==9&&args[7].equals("--expect-sha256")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineUniqueRestoration.plan(config,Paths.get(args[2]),args[3],args[4],args[5],args[6],args.length==9?args[8]:null)));
        else if(args.length==11&&args[0].equals("restore-unique"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineUniqueRestoration.execute(
                    config,Paths.get(args[2]),args[3],args[4],args[5],args[6],args[7],args[8],args[9],args[10].equals("--acknowledge-exclusive-freeze"))));
        else throw new IllegalArgumentException("PIPELINE_USAGE: run|check|status|pause|init-writer config.yml; prepare-dm-target-layout config.yml targetId --export-plan plan.json; apply-dm-target-layout config.yml targetId --plan plan.json --expect-plan-sha256 digest --confirm-offline-exclusive-writers; review-add-target original.yml candidate.yml; add-target original.yml candidate.yml --confirm-offline; migrate-local-journal original.yml candidate.yml; migrate-postgres-route original.yml candidate.yml --confirm-offline; review-postgres-staged-reshape original.yml candidate.yml --operation id --export-plan plan.json [--previous-operation id]; apply-postgres-staged-reshape original.yml candidate.yml --plan plan.json --expect-plan-sha256 digest --confirm-offline-exclusive-database [--abort]; review-postgres-cross-database-route original.yml candidate.yml [--export-plan plan.json | --verify-plan plan.json --expect-plan-sha256 digest]; apply-postgres-cross-database-route original.yml candidate.yml --plan plan.json --expect-plan-sha256 digest --state-directory path --confirm-offline-exclusive-writers [--abort]; review-postgres-bucket-exchange original.yml candidate.yml; apply-postgres-bucket-exchange original.yml candidate.yml --review-sha256 digest --operation uuid --state-directory path --confirm-offline-exclusive-readers-writers [--abort]; review-postgres-bucket-expansion original.yml candidate.yml; apply-postgres-bucket-expansion original.yml candidate.yml --review-sha256 digest --operation uuid --state-directory path --confirm-offline-exclusive-readers-writers [--abort]; migrate-mysql-journal config.yml --confirm-offline [--shared-schema] [--rollback checkpointSha256]; migrate-postgres-journal config.yml --confirm-offline [--shared-schema] [--rollback checkpointSha256]; plan-clickhouse-backup-baseline config.yml targetId existingDatabase existingTable plan.json; prepare-clickhouse-backup-baseline config.yml targetId plan.json --expect-plan-sha256 digest; review-clickhouse-data-layout config.yml targetId --confirm-offline [--draft-recovery-intent | --recovery-intent file.json | --seal-recovery-intent draft.json sealed.json --expect-intent-sha256 digest | --reserve-recovery-maintenance sealed.json --expect-intent-sha256 digest | --release-recovery-maintenance sealed.json --expect-intent-sha256 digest | --observe-recovery-quiescence sealed.json --confirm-exclusive-standalone]; migrate-clickhouse-receipts|migrate-doris-receipts|migrate-hive-receipts config.yml targetId --confirm-offline [--rollback checkpointSha256]; migrate-sqlserver-target|migrate-oracle-target config.yml targetId --confirm-offline [--peer config.yml targetId ...] [--rollback checkpointSha256]; migrate-mysql-target config.yml targetId --confirm-offline [--peer config.yml targetId ...] [--rollback checkpointSha256]; migrate-postgres-target config.yml targetId --confirm-offline [--peer config.yml targetId ...] [--rollback checkpointSha256]; migrate-postgres-ownership config.yml targetId businessSchema --confirm-offline [--peer config.yml targetId ...] [--rollback checkpointSha256]; transfer-writer candidate.yml previousAssignment journalGeneration expectedEpoch; plan-mysql-ddl config.yml originalQueryFile|--binlog failureGeneration; apply-mysql-ddl config.yml originalQueryFile|--binlog failureGeneration approvedSha256 requestUUID; plan-postgres-truncate config.yml failureGeneration; approve-postgres-truncate config.yml failureGeneration approvedSha256 requestUUID; plan-destination-gap config.yml subscriptionId errorGeneration; dispatch-destination-gap config.yml subscriptionId errorGeneration sha256; review-source config.yml [--verify-contents | --retain-contents privateDirectory]; resume config.yml subscriptionId expectedErrorGeneration; resume-pipeline config.yml expectedErrorGeneration; validate-data|validate-stage config.yml privateReportsDirectory target1,target2; validate-compare|validation-report config.yml privateReportsDirectory reportId; repair-plan config.yml reports reportId target/tableId,... actor; repair-execute config.yml reports reportId planId approvedHash actor requestUUID; preview-adoption config.yml targetId; plan-adoption config.yml targetId [--expect-sha256 digest]; adopt-existing config.yml targetId tableName digest requestUUID actor --acknowledge-exclusive-freeze; restore-adopted-unique config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor restoreRequest actor --acknowledge-exclusive-freeze; prepare-target-writer config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor writerRole reviewRequest reviewActor --acknowledge-exclusive-freeze; activate-target-writer|failback-target-writer config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor readinessReceiptSha256 requestUUID actor --acknowledge-exclusive-freeze; review-unique config.yml privateReportsDirectory reportId targetId; plan-unique-restore config.yml privateReportsDirectory reportId targetId tableId sourceIndex [--expect-sha256 digest]; restore-unique config.yml privateReportsDirectory reportId targetId tableId sourceIndex approvedDigest requestUUID actor --acknowledge-exclusive-freeze");
    }

    private static void reviewTargetAddition(String[] args)throws Exception{
        if(args.length!=3)throw new IllegalArgumentException("TARGET_ADDITION_REVIEW_USAGE: review-add-target original.yml candidate.yml");
        PostgresTargetAddition.Review result;
        try{
            var original=PipelineConfig.load(Paths.get(args[1]));
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            result=PostgresTargetAddition.review(original,candidate);
        }catch(Exception invalid){
            result=new PostgresTargetAddition.Review(PostgresTargetAddition.ReviewStatus.BLOCKED,
                    "TARGET_ADDITION_REVIEW_CONFIG_INVALID",null,null,"Check that both configuration files are readable and valid.");
        }
        System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
    }
    @FunctionalInterface
    interface WorkerRun {
        void run() throws Exception;
    }

    static void runWithGracefulShutdown(WorkerRun run, Runnable requestStop) throws Exception {
        var finished = new CountDownLatch(1);
        Thread hook = new Thread(() -> {
            requestStop.run();
            // Keep the JVM alive while the run thread closes capture and releases its journal lease.
            try { finished.await(12, TimeUnit.SECONDS); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        }, "v3-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        try {
            run.run();
        } finally {
            finished.countDown();
            try { Runtime.getRuntime().removeShutdownHook(hook); }
            catch (IllegalStateException ignored) { /* Shutdown is already in progress. */ }
        }
    }

    private static ClickHouseBackupBaselinePreparation.Settings clickHouseBackupSettings(PipelineConfig config, String targetId) throws Exception {
        var selected = config.targets.stream().filter(item -> item.id.equals(targetId)).findFirst()
                .orElseThrow(() -> ClickHouseBackupBaselinePreparation.fail("TARGET_NOT_FOUND"));
        if (selected.product != TargetProduct.CLICKHOUSE || selected.clickhouse == null
                || selected.clickhouse.backupBaseline == null || selected.clickhouse.keeperReplicas != 0
                || selected.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                || !"MYSQL".equals(config.effectiveSourceType()) || !selected.explicitTablesOnly
                || selected.tableRoutes.size() != 1 || selected.tableRoutes.getFirst().sharded())
            throw ClickHouseBackupBaselinePreparation.fail("PROFILE_UNSUPPORTED");
        var route = selected.tableRoutes.getFirst();
        return new ClickHouseBackupBaselinePreparation.Settings(config.fingerprint(), selected.id,
                PipelineConfig.clickHouseHttp(selected), selected.metadataSchema, selected.clickhouse.backupBaseline,
                route.targetNamespace(), route.targetTable());
    }

}
