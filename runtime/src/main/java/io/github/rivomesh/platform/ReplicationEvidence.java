package io.github.rivomesh.platform;

import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.util.*;

/** Evidence describes a tested build, never the version of an arbitrary live connection. */
final class ReplicationEvidence {
    private ReplicationEvidence() {}
    record Report(String product, String role, String routeId, String artifactSha256,
                  String version, String topology, List<String> operations, String report, String level) {
        Report {
            operations = List.copyOf(operations);
            if (product.isBlank() || !Set.of("SOURCE","SINK").contains(role) || routeId.isBlank()
                    || !artifactSha256.matches("[0-9a-f]{64}") || version.isBlank() || topology.isBlank()
                    || operations.isEmpty() || operations.stream().anyMatch(String::isBlank)
                    || !report.matches("[a-z0-9-]+\\.md") || !Set.of("LIVE","SIMULATED").contains(level))
                throw new IllegalArgumentException("INVALID_REPLICATION_EVIDENCE");
        }
    }
    private static final List<Report> REPORTS = read();
    private static List<Report> read() {
        try (var in = ReplicationEvidence.class.getResourceAsStream("/replication-evidence.json")) {
            return List.of(Codec.JSON.readValue(in, Report[].class));
        } catch (IOException ex) {
            throw new IllegalStateException("INVALID_REPLICATION_EVIDENCE",ex);
        }
    }

    static Map<String,Object> describe(String product, String role, String status, List<ReplicationProfile> routes) {
        var levels = new HashSet<String>();
        var detail = new LinkedHashMap<String,Object>();
        int tested=0, complete=0;
        for (var route : routes) {
            var scopes = BuildQualification.scopes(product,role,route);
            if (!scopes.isEmpty()) {
                tested++;
                if (scopes.stream().allMatch(s -> "VERIFIED".equals(s.get("status")))) complete++;
            }
            var reports = REPORTS.stream().filter(r -> product.equals(r.product()) && role.equals(r.role())
                    && route.routeId().equals(r.routeId())).toList();
            String scope = reports.stream().anyMatch(r -> r.level().equals("LIVE")) ? "LIVE"
                    : reports.isEmpty() ? "UNLINKED" : "SIMULATED";
            String maturity = route.verification() == ReplicationProfile.VerificationStatus.EXPERIMENTAL
                    ? "EXPERIMENTAL" : "DECLARED";
            detail.put(route.routeId(),Map.of("maturity",maturity,"evidence",scope,"reports",reports,
                    "buildScopes",scopes,"fidelity",BuildQualification.fidelity(product,role,route.routeId()),
                    "implementationStage",CapturePolicy.Stage.RUNTIME_INTEGRATED,
                    "selectionPolicy",CapturePolicy.selection(route)));
            levels.add(route.verification().name());
        }
        String display = levels.size()==1 ? levels.iterator().next() : "PARTIALLY_VERIFIED";
        if (!Set.of("AVAILABLE","VERIFIED").contains(status) || display.equals("VERIFIED")) display=status;
        String build = tested==0 ? "UNVERIFIED" : complete==routes.size() ? "VERIFIED" : "PARTIALLY_VERIFIED";
        return Map.of("roleStatus",status,"displayStatus",display,"buildStatus",build,"routes",detail);
    }
}
