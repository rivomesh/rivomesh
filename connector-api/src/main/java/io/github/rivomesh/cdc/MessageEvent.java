package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import java.util.*;

/** Versioned lossless wire payload. Transport epochs belong in headers, outside the immutable event hash. */
public final class MessageEvent {
    public static String eventId(String pipeline, String generation, String subscription, String logicalId) {
        return pipeline + "/" + generation + "/" + Codec.sha256(subscription + ":" + logicalId);
    }

    public static String transactionEventKey(String transactionId, String namespace, String kind) {
        return "tx:" + transactionId + ":" + namespace + ":" + kind;
    }

    public static final String DESTINATION_GAP_OBSERVED = "RIVOMESH_DESTINATION_GAP_OBSERVED_V1";
    public static final String DESTINATION_TRANSACTION_SKIPPED = "RIVOMESH_DESTINATION_TRANSACTION_SKIPPED_V1";

    public int version=ConnectorProtocol.MESSAGE_EVENT.version(),schemaVersion,ordinal,totalChanges,part,parts;
    public long sequence,rows;
    public String pipelineId,subscriptionId,generation,id,kind,namespace,tableId,transactionId,transactionKind,snapshotId,beforeKey,afterKey,contentHash;
    public SourcePosition position;
    public TableSchema schema;
    public Change change;
    public Map<String,Integer> expectedChanges=new TreeMap<>();
    public Map<String,String> attributes=new TreeMap<>();
    public Map<Integer,Change> controls=new TreeMap<>();

    public boolean supportedFormat() { return ConnectorProtocol.MESSAGE_EVENT.supports(version); }
    public void requireSupportedFormat() { ConnectorProtocol.MESSAGE_EVENT.requireSupported(version); }
}
