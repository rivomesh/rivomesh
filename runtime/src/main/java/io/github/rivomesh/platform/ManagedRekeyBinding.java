package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcTargetMaintenance.ManagedRekeyProfile.ConnectionAuthority;
import io.github.rivomesh.cdc.JdbcTargets;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Resolves only the approved target authority for a dedicated managed rekey. */
final class ManagedRekeyBinding {
    private static final Pattern SECRET = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]{0,127})}");
    private static final Pattern ROLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    record Selection(String role, String passwordReference) {
        Selection {
            if (role == null || !ROLE.matcher(role).matches() || passwordReference == null
                    || !passwordReference.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")) throw refused("MAINTENANCE_SELECTION_INVALID");
        }
    }

    record Bound(String maintenanceUrl, Selection selection) {}

    record Review(Selection selection, String operation, String previousOperation) {
        Review {
            if (selection==null || operation==null || !operation.matches("[A-Za-z0-9_-]{8,128}")
                    || previousOperation!=null&&!previousOperation.matches("[A-Za-z0-9_-]{1,128}")
                    || operation.equals(previousOperation)) throw refused("REVIEW_INVALID");
        }
    }

    record Approved(Review review, io.github.rivomesh.cdc.HashRekeyMaintenance.Approval approval) {
        void validate(String operation) {
            if (review==null || approval==null || !review.operation().equals(operation)) throw refused("APPROVAL_CHANGED");
            approval.validate();
        }
    }

    private ManagedRekeyBinding() {}

    static Bound bind(String task, String original, String candidate, Selection selection,
                      Map<String, List<String>> grants, Map<String, String> credentials) throws Exception {
        if (grants == null || credentials == null || selection == null) throw refused("MAINTENANCE_GRANT_REQUIRED");
        var before = definition(task, original, selection, grants, credentials);
        var after = definition(task, candidate, selection, grants, credentials);
        if (!before.equals(after)) throw refused("MAINTENANCE_AUTHORITY_CHANGED");
        return new Bound(requireProfile(before.product()).maintenanceUrl(before.targetUrl()), selection);
    }

    private record Authority(String product, String targetUrl, String sourceCredential) {}

    private static Authority definition(String task, String yaml, Selection selection,
                                        Map<String,List<String>> grants, Map<String,String> credentials) throws Exception {
        var document = WorkerSecretReferences.taskDocument(yaml);
        var targets = document.path("targets");
        var journal = document.path("journal");
        var source = document.path("source");
        if (!task.equals(document.path("pipelineId").asText()) || !targets.isArray() || targets.size() != 1)
            throw refused("PROFILE_UNSUPPORTED");
        var target = targets.path(0);
        String product = target.path("product").asText();
        var profile = requireProfile(product);
        if (!profile.supports(source.path("type").asText(), journal.path("product").asText(), journal.path("mode").asText()))
            throw refused("PROFILE_UNSUPPORTED");
        var targetAuthority = new ConnectionAuthority(target.path("url").textValue(), target.path("username").textValue());
        var journalAuthority = new ConnectionAuthority(journal.path("url").textValue(), journal.path("username").textValue());
        if (!profile.acceptsAuthority(targetAuthority, journalAuthority, selection.role()))
            throw refused("MAINTENANCE_AUTHORITY_CHANGED");
        var permitted = WorkerSecretReferences.permitted(yaml, grants);
        String sourceReference = reference(source.path("password"));
        String targetReference = reference(target.path("password"));
        if (!selection.passwordReference().equals(targetReference) || !targetReference.equals(reference(journal.path("password")))
                || !permitted.contains(targetReference) || !permitted.contains(sourceReference)
                || permitted.stream().anyMatch(ref -> credentials.get(ref)==null || credentials.get(ref).isBlank()))
            throw refused("MAINTENANCE_GRANT_REQUIRED");
        return new Authority(product, targetAuthority.url(), sourceReference);
    }

    private static String reference(JsonNode password) {
        if (!password.isTextual()) throw refused("MAINTENANCE_GRANT_REQUIRED");
        var name = SECRET.matcher(password.textValue());
        if (!name.matches()) throw refused("MAINTENANCE_GRANT_REQUIRED");
        return name.group(1);
    }

    private static JdbcTargetMaintenance.ManagedRekeyProfile requireProfile(String product) {
        var entry = JdbcTargets.find(product);
        var maintenance = entry == null || entry.problem() != null ? null : entry.provider().maintenance();
        var profile = maintenance == null ? null : maintenance.managedRekeyProfile();
        if (profile == null) throw refused("PROFILE_UNSUPPORTED");
        return profile;
    }

    private static IllegalArgumentException refused(String code) { return new IllegalArgumentException(LegacyJdbcOperations.rekeyCode(code)); }
}
