package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageConnectors;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Existing relational role evidence assembled from the product directories. */
final class RelationalCapabilityCatalog {
    record Evidence(Role role, Status status, String note, String noteZh, List<Profile> profiles,
                    String verificationScope, Boolean experimentalCapture, Status connectionSetup, Status sqlWorkspace,
                    Status taskJournal, String externalJournal, Status journalConnection) {
        Map<String, String> addEvidence(Map<String, String> row) {
            if (Boolean.TRUE.equals(experimentalCapture)) row.put("sourceCapture", "EXPERIMENTAL_CDC");
            if (verificationScope != null) row.put("verificationScope", verificationScope);
            if (connectionSetup != null) row.put("connectionSetup", connectionSetup.name());
            if (sqlWorkspace != null) row.put("sqlWorkspace", sqlWorkspace.name());
            if (taskJournal != null) row.put("taskJournal", taskJournal.name());
            if (externalJournal != null) row.put("externalJournal", externalJournal);
            if (journalConnection != null) row.put("journalConnection", journalConnection.name());
            return row;
        }
    }

    static final Map<String, List<Evidence>> ENTRIES = read();

    private RelationalCapabilityCatalog() {}

    private static Map<String, List<Evidence>> read() {
        try (var resource = RelationalCapabilityCatalog.class.getResourceAsStream(
                "/META-INF/rivomesh/relational-capabilities-v1.json")) {
            if (resource == null) return Map.of();
            var entries = Codec.JSON.readValue(resource, new TypeReference<Map<String, List<Evidence>>>() {});
            for (var entry : entries.entrySet()) {
                var roles = new HashSet<Role>();
                for (var evidence : entry.getValue()) {
                    if (!MessageConnectors.productId(entry.getKey()) || evidence.role() == null
                            || !roles.add(evidence.role()) || evidence.status() == null
                            || evidence.note() == null || evidence.noteZh() == null)
                        throw new IllegalStateException("RELATIONAL_CAPABILITY_CATALOG_INVALID");
                }
                entry.setValue(List.copyOf(entry.getValue()));
            }
            return Map.copyOf(entries);
        } catch (IOException invalid) {
            throw new IllegalStateException("RELATIONAL_CAPABILITY_CATALOG_INVALID", invalid);
        }
    }
}
