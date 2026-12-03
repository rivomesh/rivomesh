package io.github.rivomesh.cdc;

import java.util.List;

/** Durable receipt and stopped-layout values shared by analytical protocols and recovery commands. */
public final class AnalyticalReceipts {
    private AnalyticalReceipts() {}

    interface ReceiptTable extends AutoCloseable {
        boolean hasReceiptRoot() throws Exception;
        String verifyReceiptRoot(String progress, String expectedIdentity) throws Exception;
        void renameReceiptRoot(boolean destinationLegacy) throws Exception;
    }

    static final String CLICKHOUSE_DATA_PLAN_FORMAT = "CLICKHOUSE_ATOMIC_DATA_LAYOUT_V1";

    static String legacyDataName(String name) {
        return "rm3_" + name.substring("rm_".length());
    }

    static String dataPlanDigest(String checkpoint, List<DataRelation> relations) {
        return Codec.sha256(Codec.encode(List.of(CLICKHOUSE_DATA_PLAN_FORMAT, checkpoint, relations)));
    }

    public enum DataLayout { CURRENT, VIEW_AND_METADATA_PLAN_REQUIRED, NAME_COLLISION }

    public record DataCollision(String name, String identity, String definitionSha256) {}

    public record DataRelation(String namespace, String viewName, String viewIdentity, String dataNamespace,
                               String dataName, String dataIdentity, String currentDataName, DataLayout status,
                               String dataDefinitionSha256, String viewDefinitionSha256, String schemaRecordId,
                               String schemaRecordSha256, String plannedViewQuerySha256, DataCollision collision) {}

    public record DataReview(String target, String generation, long acknowledged, String receiptTableIdentity,
                             List<DataRelation> relations, String planFormat, String checkpointSha256,
                             String planSha256) {}

}
