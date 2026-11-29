package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** Resolves only the approved target authority for a dedicated managed rekey. */
final class ManagedPostgresRekeyProfile {
    private static final Pattern SECRET = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]{0,127})}");
    private static final Pattern ROLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");
    private static final Pattern DATABASE = Pattern.compile("/[A-Za-z_][A-Za-z0-9_]{0,62}");
    private static final Set<String> LOOPBACK = Set.of("127.0.0.1", "[::1]", "::1");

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

    record Approved(Review review, io.github.rivomesh.cdc.PostgresHashRekeyMaintenance.Approval approval) {
        void validate(String operation) {
            if (review==null || approval==null || !review.operation().equals(operation)) throw refused("APPROVAL_CHANGED");
            approval.validate();
        }
    }

    private ManagedPostgresRekeyProfile() {}

    static Bound bind(String task, String original, String candidate, Selection selection,
                      Map<String, List<String>> grants, Map<String, String> credentials) throws Exception {
        if (grants == null || credentials == null || selection == null) throw refused("MAINTENANCE_GRANT_REQUIRED");
        var before = definition(task, original, selection, grants, credentials);
        var after = definition(task, candidate, selection, grants, credentials);
        if (!before.equals(after)) throw refused("MAINTENANCE_AUTHORITY_CHANGED");
        return new Bound(maintenance(before.targetUrl()), selection);
    }

    private record Authority(String targetUrl, String mysqlCredential) {}

    private static Authority definition(String task, String yaml, Selection selection,
                                        Map<String,List<String>> grants, Map<String,String> credentials) throws Exception {
        var document = WorkerSecretReferences.taskDocument(yaml);
        var targets = document.path("targets");
        var journal = document.path("journal");
        var source = document.path("source");
        if (!task.equals(document.path("pipelineId").asText()) || !targets.isArray() || targets.size()!=1
                || !"MYSQL".equals(source.path("type").asText())
                || !"POSTGRESQL".equals(targets.path(0).path("product").asText())
                || !"POSTGRESQL".equals(journal.path("product").asText()) || !"EXTERNAL".equals(journal.path("mode").asText()))
            throw refused("PROFILE_UNSUPPORTED");
        var target = targets.path(0);
        String postgresUrl = target.path("url").textValue();
        if (postgresUrl == null || !postgresUrl.equals(journal.path("url").textValue())
                || !selection.role().equals(journal.path("username").textValue())
                || !selection.role().equals(target.path("username").textValue())) throw refused("MAINTENANCE_AUTHORITY_CHANGED");
        var permitted = WorkerSecretReferences.permitted(yaml, grants);
        String sourceReference = reference(source.path("password"));
        String targetReference = reference(target.path("password"));
        if (!selection.passwordReference().equals(targetReference) || !targetReference.equals(reference(journal.path("password")))
                || !permitted.contains(targetReference) || !permitted.contains(sourceReference)
                || permitted.stream().anyMatch(ref -> credentials.get(ref)==null || credentials.get(ref).isBlank()))
            throw refused("MAINTENANCE_GRANT_REQUIRED");
        return new Authority(postgresUrl, sourceReference);
    }

    private static String reference(JsonNode password) {
        if (!password.isTextual()) throw refused("MAINTENANCE_GRANT_REQUIRED");
        var name = SECRET.matcher(password.textValue());
        if (!name.matches()) throw refused("MAINTENANCE_GRANT_REQUIRED");
        return name.group(1);
    }

    private static String maintenance(String jdbcUrl) {
        if (!jdbcUrl.startsWith("jdbc:postgresql://") || jdbcUrl.getBytes(StandardCharsets.UTF_8).length > 1024)
            throw refused("MAINTENANCE_ENDPOINT_INVALID");
        URI uri;
        try { uri = URI.create(jdbcUrl.substring(5)); }
        catch (IllegalArgumentException failure) { throw refused("MAINTENANCE_ENDPOINT_INVALID"); }
        String query = uri.getRawQuery();
        if (uri.getHost()==null || uri.getRawUserInfo()!=null || uri.getRawFragment()!=null || uri.getPort()==0 || uri.getPort()>65535
                || uri.getRawPath()==null || !DATABASE.matcher(uri.getRawPath()).matches() || "/postgres".equals(uri.getRawPath()))
            throw refused("MAINTENANCE_ENDPOINT_INVALID");
        if (!Objects.equals(query, "sslmode=verify-full") && !(LOOPBACK.contains(uri.getHost()) && Objects.equals(query, "sslmode=disable")))
            throw refused("MAINTENANCE_ENDPOINT_INVALID");
        return "jdbc:postgresql://" + uri.getRawAuthority() + "/postgres?" + query;
    }

    private static IllegalArgumentException refused(String code) { return new IllegalArgumentException("POSTGRES_REKEY_"+code); }
}
