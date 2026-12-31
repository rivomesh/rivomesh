package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
        if(PreparedMessageTargets.reviewCommand(args[0])){
            Object result=PreparedMessageTargets.reviewCommand(args);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
            return;
        }
        String preparedAppend=PreparedMessageTargets.appendUsage(args[0]);
        var path=Paths.get(args[1]).toAbsolutePath().normalize();
        var publication = args.length == 2 && "run".equals(args[0]) ? PublicationReceiptProtocol.installed() : null;
        String publicationGrant = publication == null ? null : System.getenv(publication.workerGrantVariable());
        PipelineConfig config = PipelineConfig.load(path, publicationGrant);
        var receiptReview = args.length == 4 ? TargetRecoveryCompatibility.receiptReview(args[0]) : null;
        var maintenance = TargetRecoveryCompatibility.maintenanceCommand(args[0]);
        var journalMigration = JournalStores.migrationCommand(args[0]);
        var jdbcMaintenance = JdbcMaintenanceCommands.find(args);
        var receiptMigration = ReceiptMigrations.command(args[0]);
        var schemaCommand = SourceSchemaWorkflows.command(args);
        if(args.length==2&&args[0].equals("run")){
            if (config.journal.replicateLocalJournal) throw new IllegalArgumentException("DATA_REPLICA_RUNTIME_REQUIRED");
            try(PipelineEngine engine=new PipelineEngine(config)){
                runWithGracefulShutdown(engine::run, engine::requestStop);
            }
        }else if(args.length==2&&args[0].equals("check")){
            var result = PipelineEngine.check(config);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
            TargetPreflightReviews.requireCliAdmission(result);
        }
        else if(preparedAppend!=null){
            if(args.length!=6||!"--broker-tools".equals(args[3])||!"--confirm-offline".equals(args[5]))
                throw new IllegalArgumentException(preparedAppend);
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    OfflineTargetAddition.applyPreparedMessage(config,candidate,Paths.get(args[4]))));
        }
        else if(args[0].equals("add-target")){
            if(args.length!=4||!"--confirm-offline".equals(args[3]))
                throw new IllegalArgumentException("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED");
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(OfflineTargetAddition.apply(config,candidate)));
        }
        else if (receiptMigration != null) {
            var workflow = new ReceiptLayoutExecution(receiptMigration.product());
            Object result;
            if (receiptMigration.apply()) {
                if (args.length != 8 || !"--plan".equals(args[3]) || !"--expect-plan-sha256".equals(args[5])
                        || !"--confirm-offline-exclusive-writers".equals(args[7]))
                    throw new IllegalArgumentException(receiptMigration.usageError());
                result = workflow.apply(config, args[2], Paths.get(args[4]), args[6], true);
            } else {
                if (args.length != 5 || !"--export-plan".equals(args[3]))
                    throw new IllegalArgumentException(receiptMigration.usageError());
                result = workflow.export(config, args[2], Paths.get(args[4]));
            }
            System.out.println(Codec.encode(result));
        }
        else if(args.length==3&&args[0].equals("migrate-local-journal"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    LocalJournalNamespaceMigration.copy(config,PipelineConfig.load(Paths.get(args[2])))));
        else if (maintenance != null) {
            Object result = maintenance.execute(config, args);
            System.out.println(maintenance.prettyPrint()
                    ? Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result) : Codec.encode(result));
        }
        else if (jdbcMaintenance != null) {
            var result = JdbcMaintenanceCommands.execute(jdbcMaintenance, config, args);
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        }
        else if (journalMigration != null) {
            if (args.length < 3 || !args[2].equals("--confirm-offline"))
                throw new IllegalArgumentException(journalMigration.code("CONFIRM_OFFLINE_REQUIRED"));
            boolean shared = args.length > 3 && args[3].equals("--shared-schema");
            int rollback = shared ? 4 : 3;
            if (args.length != rollback && (args.length != rollback + 2 || !args[rollback].equals("--rollback")))
                throw new IllegalArgumentException(journalMigration.code("ARGS_INVALID"));
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    JournalObjectMigration.migrate(config, journalMigration, args.length == rollback ? null : args[rollback + 1], shared)));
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
        else if (schemaCommand != null) {
            Object result = schemaCommand.operation().execute(config,args);
            System.out.println(schemaCommand.prettyPrint()
                    ? Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result) : Codec.encode(result));
        }
        else if(receiptReview != null)
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    receiptReview.inspectReceipt(config, args[2], Long.parseLong(args[3]))));
        else if(args.length==4&&(args[0].equals("review-destination-receipt")||args[0].equals("review-materialized-recovery")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(DestinationReceiptReview.inspect(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==4&&args[0].equals("plan-destination-gap"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    DestinationGapNotice.review(config,args[2],Long.parseLong(args[3]))));
        else if(args.length==5&&args[0].equals("dispatch-destination-gap"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    DestinationGapNotice.dispatch(config,args[2],Long.parseLong(args[3]),args[4],()->{})));
        else if(args.length == 4 && MessageRecoveryV1.REVIEW_CLI_COMMAND.equals(args[0]))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    MessageReceiptReviewAccess.inspect(config, args[2], Long.parseLong(args[3]))));
        else if(args.length==2&&args[0].equals("pause"))System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineControls.pause(config)));
        else if(args.length==2 && args[0].equals("dataset-status")) {
            try (var journal = new JdbcJournal(config.existingJournalSettings())) {
                System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                        io.github.rivomesh.cdc.DatasetDiagnostics.inspect(config,journal)));
            }
        }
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
                    PipelineAdoptionPlan.restoreUnique(config,args[2],new TargetBaselineAdoption.Approval(args[3],args[4],args[5],args[6]),
                            new io.github.rivomesh.api.JdbcAdoptedUnique.Approval(args[7],args[8]),args[9].equals("--acknowledge-exclusive-freeze"))));
        else if(args.length==11&&args[0].equals("prepare-target-writer"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.prepareWriter(config,args[2],new TargetBaselineAdoption.Approval(args[3],args[4],args[5],args[6]),
                            new io.github.rivomesh.api.JdbcWriterAdministration.ReadinessApproval(args[7],args[8],args[9]),args[10].equals("--acknowledge-exclusive-freeze"))));
        else if(args.length==11&&(args[0].equals("activate-target-writer")||args[0].equals("failback-target-writer")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                    PipelineAdoptionPlan.transitionWriter(config,args[2],new TargetBaselineAdoption.Approval(args[3],args[4],args[5],args[6]),
                            args[7],new io.github.rivomesh.api.JdbcWriterAdministration.HandoffApproval(args[8],args[9]),args[10].equals("--acknowledge-exclusive-freeze"),
                            args[0].equals("failback-target-writer"))));
        else if(args.length==5&&args[0].equals("review-unique"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineConstraintReview.inspect(config,Paths.get(args[2]),args[3],args[4])));
        else if(args[0].equals("plan-unique-restore")&&(args.length==7||args.length==9&&args[7].equals("--expect-sha256")))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineUniqueRestoration.plan(config,Paths.get(args[2]),args[3],args[4],args[5],args[6],args.length==9?args[8]:null)));
        else if(args.length==11&&args[0].equals("restore-unique"))
            System.out.println(Codec.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(PipelineUniqueRestoration.execute(
                    config,Paths.get(args[2]),args[3],args[4],args[5],args[6],args[7],args[8],args[9],args[10].equals("--acknowledge-exclusive-freeze"))));
        else throw new IllegalArgumentException("PIPELINE_USAGE: run|check|status|dataset-status|pause|init-writer config.yml; " + ReceiptMigrations.usage() + "; review-add-target original.yml candidate.yml; add-target original.yml candidate.yml --confirm-offline; migrate-local-journal original.yml candidate.yml; " + JdbcMaintenanceCommands.routeUsage() + "; " + JournalStores.migrationUsage() + "; " + TargetRecoveryCompatibility.maintenanceUsage() + "; " + JdbcMaintenanceCommands.layoutUsage() + "; transfer-writer candidate.yml previousAssignment journalGeneration expectedEpoch; " + SourceSchemaWorkflows.usage() + "; " + JdbcMaintenanceCommands.sourceUsage() + "; plan-destination-gap config.yml subscriptionId errorGeneration; dispatch-destination-gap config.yml subscriptionId errorGeneration sha256; review-source config.yml [--verify-contents | --retain-contents privateDirectory]; resume config.yml subscriptionId expectedErrorGeneration; resume-pipeline config.yml expectedErrorGeneration; validate-data|validate-stage config.yml privateReportsDirectory target1,target2; validate-compare|validation-report config.yml privateReportsDirectory reportId; repair-plan config.yml reports reportId target/tableId,... actor; repair-execute config.yml reports reportId planId approvedHash actor requestUUID; preview-adoption config.yml targetId; plan-adoption config.yml targetId [--expect-sha256 digest]; adopt-existing config.yml targetId tableName digest requestUUID actor --acknowledge-exclusive-freeze; restore-adopted-unique config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor restoreRequest actor --acknowledge-exclusive-freeze; prepare-target-writer config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor writerRole reviewRequest reviewActor --acknowledge-exclusive-freeze; activate-target-writer|failback-target-writer config.yml targetId tableName adoptionDigest adoptionRequest adoptionActor readinessReceiptSha256 requestUUID actor --acknowledge-exclusive-freeze; review-unique config.yml privateReportsDirectory reportId targetId; plan-unique-restore config.yml privateReportsDirectory reportId targetId tableId sourceIndex [--expect-sha256 digest]; restore-unique config.yml privateReportsDirectory reportId targetId tableId sourceIndex approvedDigest requestUUID actor --acknowledge-exclusive-freeze");
    }

    private static void reviewTargetAddition(String[] args)throws Exception{
        if(args.length!=3)throw new IllegalArgumentException("TARGET_ADDITION_REVIEW_USAGE: review-add-target original.yml candidate.yml");
        OfflineTargetAddition.Review result;
        try{
            var original=PipelineConfig.load(Paths.get(args[1]));
            var candidate=PipelineConfig.load(Paths.get(args[2]));
            result=OfflineTargetAddition.review(original,candidate);
        }catch(Exception invalid){
            result=new OfflineTargetAddition.Review(OfflineTargetAddition.ReviewStatus.BLOCKED,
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


}
