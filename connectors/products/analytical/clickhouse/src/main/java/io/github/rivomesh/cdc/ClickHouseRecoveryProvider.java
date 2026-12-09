package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalMaintenanceProvider;

import java.nio.file.Path;
import java.util.List;

/** Versioned maintenance operations for the existing ClickHouse receipt and backup workflow. */
public interface ClickHouseRecoveryProvider extends AnalyticalMaintenanceProvider {
    record BackupRequest(Settings settings, ClickHouseOptions.BackupBaseline backup,
                         String targetNamespace, String targetTable) {}

    Object planBackup(BackupRequest request, String database, String table, Path plan,
                      String operator, String credential) throws Exception;
    Object prepareBackup(BackupRequest request, Path plan, String approvedDigest,
                         String operator, String credential) throws Exception;
    DataSession openDataSession(Settings settings, Login observer) throws Exception;

    interface DataSession extends AnalyticalReceiptTable {
        List<AnalyticalReceipts.DataRelation> reviewDataLayout(Runnable verifyFence) throws Exception;
        ClickHouseDataLayoutRecovery.Intent draftDataRecovery(AnalyticalReceipts.DataReview review,
                                                              Runnable verifyFence) throws Exception;
        ClickHouseDataLayoutRecovery.Observation observeDataRecovery(ClickHouseDataLayoutRecovery.Intent intent,
                AnalyticalReceipts.DataRelation relation, Runnable verifyFence) throws Exception;
        void recheckDataReviewReceipt() throws Exception;
        void verifyDataQuiescenceProfile(String observer, Runnable verifyFence) throws Exception;
        ClickHouseQuiescenceEvidence.Sample observeDataQuiescence(String publisher,
                AnalyticalReceipts.DataRelation relation, Runnable verifyFence) throws Exception;
    }
}
