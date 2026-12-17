package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.api.WorkerDiagnosticProvider;
import io.github.rivomesh.cdc.Codec;

import java.util.List;

import static io.github.rivomesh.api.WorkerDiagnosticProvider.copyText;

/** Restricts the persisted evidence to fields from the GaussDB capture protocol. */
public final class GaussWorkerDiagnostics implements WorkerDiagnosticProvider {
    @Override public void copyEvidence(String code, JsonNode input, ObjectNode context) {
        if ("GAUSSDB_DDL_ROW_STREAM_UNVERIFIED".equals(code) || "GAUSSDB_DDL_ROW_XID_MISMATCH".equals(code)) {
            var proof = input.path("gaussRowProof");
            var safe = Codec.JSON.createObjectNode();
            for (String key : List.of("ddlCsn","rowCsn")) copyText(proof,safe,key,"[1-9][0-9]{0,19}");
            for (String key : List.of("sameXid","hasDdl")) copyText(proof,safe,key,"true|false");
            copyText(proof,safe,"rowCount","[0-9]{1,10}");
            if (safe.size()==5) context.set("gaussRowProof",safe);
        }
        if ("GAUSSDB_DDL_PROOF_TIMEOUT".equals(code)) {
            var proof = input.path("gaussProofTimeout");
            var safe = Codec.JSON.createObjectNode();
            copyText(proof,safe,"stream","DDL|ROWS");
            for (String key : List.of("cut","packets","commits","empty","lastCsn"))
                copyText(proof,safe,key,"[0-9]{1,20}");
            if (safe.size()==6) {
                for (String key : List.of("elapsedSeconds","readerAdvances")) copyText(proof,safe,key,"[0-9]{1,10}");
                context.set("gaussProofTimeout",safe);
            }
        }
        var dnAccess = input.path("gaussDnReplicationAccess");
        if (GaussDbCnSlots.DN_REPLICATION_AUTH_REQUIRED.equals(code) && dnAccess.isObject()) {
            var evidence = Codec.JSON.createObjectNode();
            copyText(dnAccess,evidence,"node","[A-Za-z_][A-Za-z0-9_]{0,62}");
            int port = dnAccess.path("port").asInt(-1);
            if (dnAccess.path("port").isInt() && port > 0 && port <= 65535) evidence.put("port",port);
            if (!evidence.isEmpty()) context.set("gaussDnReplicationAccess",evidence);
        }
        var slotPosition = input.path("gaussSlotPosition");
        if ("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL".equals(code) && slotPosition.path("configuredStart").isBoolean()) {
            var evidence = Codec.JSON.createObjectNode().put("configuredStart",slotPosition.get("configuredStart").booleanValue());
            copyText(slotPosition,evidence,"slot","[a-z_][a-z0-9_]{0,62}");
            copyText(slotPosition,evidence,"node","[^\\p{Cntrl}]{1,128}");
            for (String key : List.of("requiredCsn","confirmedCsn")) copyText(slotPosition,evidence,key,"[0-9]{1,20}");
            if (evidence.size() == 5) context.set("gaussSlotPosition",evidence);
        }
        var timeout = input.path("gaussSlotQueryTimeoutSeconds");
        if (timeout.isMissingNode()) timeout = input.path("gaussSlotReadTimeoutSeconds");
        if (("GAUSSDB_CDC_SLOT_READ_INTERRUPTED".equals(code) || "GAUSSDB_CDC_SLOT_ACK_INTERRUPTED".equals(code))
                && timeout.isInt()
                && timeout.intValue() > 0 && timeout.intValue() <= Integer.MAX_VALUE / 1000)
            context.put("gaussSlotQueryTimeoutSeconds",timeout.intValue());
        var ddl = input.path("gaussDdl");
        if (ddl.isObject() && ddl.path("statements").isInt() && ddl.path("mixed").isBoolean()) {
            var evidence = context.putObject("gaussDdl").put("statements",ddl.get("statements").intValue())
                    .put("mixed",ddl.get("mixed").booleanValue());
            copyText(ddl,evidence,"commitLsn","[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}");
            copyText(ddl,evidence,"commitCsn","[1-9][0-9]{0,19}");
            copyText(ddl,evidence,"transactionDigest","[a-f0-9]{64}");
            var examples = evidence.putArray("examples");
            for (var example : ddl.path("examples")) {
                if (examples.size() >= 8) break;
                var item = examples.addObject();
                copyText(example,item,"format","TDDL|JDDL");
                copyText(example,item,"operation","[A-Z_]{1,16}");
                copyText(example,item,"kind","[A-Z_]{1,20}");
                copyText(example,item,"shape","T[1-8][.]C[1-8] VARCHAR[(][1-9][0-9]{0,3}[)]");
            }
        }
    }

    @Override public String event(String message) {
        return GaussDbCnSlots.DN_CHECK_SKIPPED.equals(message) ? "GAUSS_CN_DN_CHECK_SKIPPED" : null;
    }
}
