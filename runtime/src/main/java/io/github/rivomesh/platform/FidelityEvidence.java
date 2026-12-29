package io.github.rivomesh.platform;

import java.util.*;

/** Optional type-level results in a pinned qualification route. Never changes replication status. */
final class FidelityEvidence {
    private FidelityEvidence() {}

    record Report(String type, String version, String topology, String artifactSha256, String reportSha256,
                  String level, boolean positive, boolean negative, boolean readback) {
        Report {
            if (type.isBlank() || version.isBlank() || topology.isBlank()
                    || !artifactSha256.matches("[a-f0-9]{64}") || !reportSha256.matches("[a-f0-9]{64}")
                    || !Set.of("LIVE", "SIMULATED").contains(level))
                throw new IllegalArgumentException("INVALID_FIDELITY_REPORT");
        }
    }

    record Result(String type, String version, String topology, String status, List<String> missing) {}

    record Coverage(List<String> types, List<Report> reports) {
        Coverage {
            types = List.copyOf(types);
            reports = List.copyOf(reports);
            if (types.isEmpty() || types.stream().anyMatch(String::isBlank) || new HashSet<>(types).size() != types.size())
                throw new IllegalArgumentException("INVALID_FIDELITY_TYPES");
        }

        List<Result> evaluate(String artifact, List<BuildQualification.Scope> scopes) {
            var results = new ArrayList<Result>();
            for (var scope : scopes) for (var type : types) {
                var matching = reports.stream().filter(r -> type.equals(r.type())
                        && artifact.equals(r.artifactSha256()) && scope.version().equals(r.version())
                        && scope.topology().equals(r.topology()) && "LIVE".equals(r.level())).toList();
                var missing = new ArrayList<String>();
                if (matching.isEmpty()) missing.add("LIVE_REPORT");
                else if (matching.size() > 1) missing.add("AMBIGUOUS_REPORT");
                else {
                    var report = matching.getFirst();
                    if (!report.positive()) missing.add("POSITIVE");
                    if (!report.negative()) missing.add("NEGATIVE");
                    if (!report.readback()) missing.add("READBACK");
                }
                results.add(new Result(type, scope.version(), scope.topology(),
                        missing.isEmpty() ? "VERIFIED" : "UNVERIFIED", List.copyOf(missing)));
            }
            return List.copyOf(results);
        }
    }
}
