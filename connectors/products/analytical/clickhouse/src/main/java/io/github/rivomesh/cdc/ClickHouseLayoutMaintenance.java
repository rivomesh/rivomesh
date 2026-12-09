package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalMaintenanceProvider.Context;
import io.github.rivomesh.api.AnalyticalMaintenanceProvider.DataCut;
import io.github.rivomesh.api.AnalyticalMaintenanceProvider.Target;
import io.github.rivomesh.api.AnalyticalTargetProvider.Login;
import io.github.rivomesh.api.TaskScope;

import java.net.URI;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import static io.github.rivomesh.cdc.AnalyticalReceipts.*;

/** Offline layout and writable backup preparation for the legacy Atomic profile. */
final class ClickHouseLayoutMaintenance {
    private static final String REVIEW = "CLICKHOUSE_DATA_LAYOUT_REVIEW";
    private static final String MAINTENANCE = "CLICKHOUSE_DATA_MAINTENANCE";
    private static final String BACKUP = "CLICKHOUSE_WRITABLE_BACKUP_SEED";
    private final ClickHouseRecoveryProvider provider;

    ClickHouseLayoutMaintenance(ClickHouseRecoveryProvider provider) {
        this.provider = provider;
    }

    Object run(String operation, String[] args, Context context) throws Exception {
        return switch (operation) {
            case "PLAN_BACKUP" -> {
                if (args.length != 6) throw new IllegalArgumentException(BACKUP + "_PLAN_USAGE");
                yield provider.planBackup(backupRequest(context), args[3], args[4], Path.of(args[5]),
                        System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_USER"),
                        System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD"));
            }
            case "PREPARE_BACKUP" -> {
                if (args.length != 6 || !"--expect-plan-sha256".equals(args[4]))
                    throw new IllegalArgumentException(BACKUP + "_PREPARE_USAGE");
                yield provider.prepareBackup(backupRequest(context), Path.of(args[3]), args[5],
                        System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_USER"),
                        System.getenv("RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD"));
            }
            case "DATA_LAYOUT" -> reviewCommand(context, args);
            default -> throw new IllegalArgumentException("ANALYTICAL_MAINTENANCE_COMMAND_UNSUPPORTED");
        };
    }

    private Object reviewCommand(Context context, String[] args) throws Exception {
        if (args.length < 4 || !args[3].equals("--confirm-offline"))
            throw new IllegalArgumentException(REVIEW + "_CONFIRM_OFFLINE_REQUIRED");
        if (args.length == 4) return reviewData(context);
        if (args.length == 5 && "--draft-recovery-intent".equals(args[4])) return draft(context);
        if (args.length == 6 && "--recovery-intent".equals(args[4]))
            return review(context, ClickHouseDataLayoutRecovery.readIntent(Path.of(args[5])));
        if (args.length == 9 && "--seal-recovery-intent".equals(args[4]) && "--expect-intent-sha256".equals(args[7]))
            return seal(context, ClickHouseDataLayoutRecovery.readIntent(Path.of(args[5])), args[8], Path.of(args[6]));
        if (args.length == 8 && Set.of("--reserve-recovery-maintenance", "--release-recovery-maintenance").contains(args[4])
                && "--expect-intent-sha256".equals(args[6]))
            return updateMaintenance(context, Path.of(args[5]), args[7], "--reserve-recovery-maintenance".equals(args[4]));
        if (args.length == 7 && "--observe-recovery-quiescence".equals(args[4])
                && "--confirm-exclusive-standalone".equals(args[6]))
            return observeQuiescence(context, Path.of(args[5]), System.getenv("RIVOMESH_CLICKHOUSE_OBSERVER_USER"),
                    System.getenv("RIVOMESH_CLICKHOUSE_OBSERVER_PASSWORD"));
        throw new IllegalArgumentException(REVIEW + "_ARGS_INVALID");
    }

    private static ClickHouseRecoveryProvider.BackupRequest backupRequest(Context context) {
        var target = backupTarget(context);
        var scope = target.scope();
        var options = target.settings().options();
        if (!options.containsKey("backupBaseline") || replicas(options) != 0
                || scope.mode() != TaskScope.Mode.INCREMENTAL_ONLY || !"MYSQL".equals(scope.sourceProduct())
                || !scope.explicitTablesOnly() || target.route() == null)
            throw new IllegalStateException(BACKUP + "_PROFILE_UNSUPPORTED");
        return new ClickHouseRecoveryProvider.BackupRequest(target.settings(),
                Codec.decode(options.get("backupBaseline"), ClickHouseOptions.BackupBaseline.class),
                target.route().namespace(), target.route().table());
    }

    private static Target backupTarget(Context context) {
        try {
            return context.target(BACKUP + "_TARGET_NOT_FOUND", BACKUP + "_PROFILE_UNSUPPORTED");
        } catch (IllegalArgumentException invalid) {
            String code = invalid.getMessage();
            if ((BACKUP + "_TARGET_NOT_FOUND").equals(code) || (BACKUP + "_PROFILE_UNSUPPORTED").equals(code))
                throw new IllegalStateException(code);
            throw invalid;
        }
    }

    DataReview reviewData(Context context) throws Exception {
        return withData(context, false, null, (cut, materializer, identity) -> layout(context, cut, materializer, identity),
                (result, cut) -> result);
    }

    ClickHouseDataLayoutRecovery.Intent draft(Context context) throws Exception {
        requireMaintenanceProfile(context);
        return withData(context, false, null, (cut, materializer, identity) -> {
            var intent = materializer.draftDataRecovery(layout(context, cut, materializer, identity), cut::verify);
            var verified = inspect(context, intent, ClickHouseDataLayoutRecovery.validate(intent),
                    cut, materializer, identity);
            if (verified.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_DRAFT_CATALOG_CHANGED");
            return intent;
        }, (result, cut) -> result);
    }

    private static DataReview layout(Context context, DataCut cut, ClickHouseRecoveryProvider.DataSession materializer,
                                     String identity) throws Exception {
        var relations = materializer.reviewDataLayout(cut::verify);
        String checkpoint = cut.checkpoint(CLICKHOUSE_DATA_PLAN_FORMAT, identity);
        return new DataReview(context.targetId(), cut.generation(), cut.sequence(), identity, relations,
                CLICKHOUSE_DATA_PLAN_FORMAT, checkpoint, dataPlanDigest(checkpoint, relations));
    }

    ClickHouseDataLayoutRecovery.Report review(Context context, ClickHouseDataLayoutRecovery.Intent intent) throws Exception {
        return review(context, intent, (report, cut) -> report);
    }

    ClickHouseDataLayoutRecovery.Report seal(Context context, ClickHouseDataLayoutRecovery.Intent intent,
                                            String approvedDigest, Path output) throws Exception {
        requireApproval(intent, approvedDigest);
        return review(context, intent, (report, cut) -> {
            if (report.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_SEAL_REQUIRES_ORIGINAL_STATE");
            cut.requireInactive();
            ClickHouseDataLayoutRecovery.writeSeal(output, intent, approvedDigest);
            return report;
        });
    }

    ClickHouseDataLayoutRecovery.Report updateMaintenance(Context context, Path sealedIntent, String approvedDigest,
                                                          boolean reserve) throws Exception {
        requireMaintenanceProfile(context);
        var intent = ClickHouseDataLayoutRecovery.readSealedIntent(sealedIntent);
        requireApproval(intent, approvedDigest);
        return review(context, intent, (report, cut) -> {
            if (report.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException(MAINTENANCE + "_REQUIRES_ORIGINAL_STATE");
            cut.changeMaintenance(approvedDigest, reserve);
            return report.withMaintenance(reserve);
        });
    }

    private static void requireApproval(ClickHouseDataLayoutRecovery.Intent intent, String approvedDigest) {
        if (!ClickHouseDataLayoutRecovery.intentDigest(intent).equals(approvedDigest))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_RECOVERY_APPROVAL_MISMATCH");
    }

    ClickHouseQuiescenceEvidence.Report observeQuiescence(Context context, Path sealedIntent, String observer,
                                                         String password) throws Exception {
        requireMaintenanceProfile(context);
        var target = context.target("SINK_ID_INVALID", "CLICKHOUSE_DATA_QUIESCENCE_PROFILE_UNSUPPORTED");
        var login = target.settings().login();
        if (target.extensionProfile() || !"http".equals(URI.create(login.endpoint()).getScheme()))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_QUIESCENCE_PROFILE_UNSUPPORTED");
        if (observer == null || observer.isBlank() || password == null || observer.equals(login.username()))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_QUIESCENCE_SEPARATE_OBSERVER_REQUIRED");
        var intent = ClickHouseDataLayoutRecovery.readSealedIntent(sealedIntent);
        var relation = ClickHouseDataLayoutRecovery.validate(intent);
        return withData(context, true, new Login(login.endpoint(), observer, password), (cut, materializer, identity) -> {
            materializer.verifyDataQuiescenceProfile(observer, cut::verify);
            var first = materializer.observeDataQuiescence(login.username(), relation, cut::verify);
            var recovered = inspect(context, intent, relation, cut, materializer, identity);
            if (recovered.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_QUIESCENCE_REQUIRES_ORIGINAL_STATE");
            var last = materializer.observeDataQuiescence(login.username(), relation, cut::verify);
            return ClickHouseQuiescenceEvidence.review(recovered, first, last);
        }, (report, cut) -> report);
    }

    private static void requireMaintenanceProfile(Context context) {
        if (!context.singleTargetLocalJournal())
            throw new IllegalArgumentException(MAINTENANCE + "_PROFILE_UNSUPPORTED");
    }

    private ClickHouseDataLayoutRecovery.Report review(Context context, ClickHouseDataLayoutRecovery.Intent intent,
                                                      DataConfirmation<ClickHouseDataLayoutRecovery.Report> confirmation)
            throws Exception {
        var relation = ClickHouseDataLayoutRecovery.validate(intent);
        return withData(context, true, null, (cut, materializer, identity) ->
                inspect(context, intent, relation, cut, materializer, identity), confirmation);
    }

    private static ClickHouseDataLayoutRecovery.Report inspect(Context context, ClickHouseDataLayoutRecovery.Intent intent,
            DataRelation relation, DataCut cut, ClickHouseRecoveryProvider.DataSession materializer, String identity)
            throws Exception {
        String checkpoint = cut.originalCheckpoint(CLICKHOUSE_DATA_PLAN_FORMAT, identity,
                ClickHouseDataLayoutRecovery.intentDigest(intent));
        ClickHouseDataLayoutRecovery.Observation observation = null;
        if (checkpoint.equals(intent.review().checkpointSha256())) {
            var first = materializer.observeDataRecovery(intent, relation, cut::verify);
            var last = materializer.observeDataRecovery(intent, relation, cut::verify);
            if (first.equals(last)) observation = last;
        }
        return ClickHouseDataLayoutRecovery.report(intent, context.targetId(), cut.generation(), cut.sequence(), identity,
                checkpoint, observation).withMaintenance(cut.maintenanceActive());
    }

    @FunctionalInterface private interface DataWork<T> {
        T inspect(DataCut cut, ClickHouseRecoveryProvider.DataSession materializer, String identity) throws Exception;
    }

    @FunctionalInterface private interface DataConfirmation<T> {
        T afterReceiptCheck(T result, DataCut cut) throws Exception;
    }

    private <T> T withData(Context context, boolean allowMaintenance, Login observer, DataWork<T> work,
                           DataConfirmation<T> confirmation) throws Exception {
        var target = context.target("SINK_ID_INVALID", REVIEW + "_PROFILE_UNSUPPORTED");
        if (target.extensionProfile() || replicas(target.settings().options()) > 0)
            throw new IllegalArgumentException(REVIEW + "_PROFILE_UNSUPPORTED");

        String maintenanceRequired = observer == null ? null : "CLICKHOUSE_DATA_QUIESCENCE_MAINTENANCE_REQUIRED";
        return context.withDataCut(REVIEW, allowMaintenance, maintenanceRequired, cut -> {
            try (var materializer = provider.openDataSession(cut.settings(), observer)) {
                cut.verify();
                String identity = materializer.verifyReceiptRoot(cut.progress(), cut.receiptIdentity());
                T result = work.inspect(cut, materializer, identity);
                cut.verify();
                materializer.recheckDataReviewReceipt();
                cut.verify();
                result = confirmation.afterReceiptCheck(result, cut);
                cut.verify();
                return result;
            }
        });
    }

    private static int replicas(Map<String, String> options) {
        return Integer.parseInt(options.getOrDefault("keeperReplicas", "0"));
    }
}
