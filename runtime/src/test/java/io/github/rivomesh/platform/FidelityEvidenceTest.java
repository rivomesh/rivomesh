package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.Codec;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class FidelityEvidenceTest {
    private final String artifact = "a".repeat(64);
    private final List<BuildQualification.Scope> scopes = List.of(
            new BuildQualification.Scope("8", "single", "test", artifact, List.of(), List.of(), false));

    private FidelityEvidence.Report proof(String version, String topology, String sha, String level, boolean negative) {
        return new FidelityEvidence.Report("decimal", version, topology, sha, "b".repeat(64), level, true, negative, true);
    }

    @Test void retainHistoryAndDoNotPoolReports() {
        var coverage = new FidelityEvidence.Coverage(List.of("decimal", "uuid"), List.of(
                proof("7", "single", artifact, "LIVE", true), proof("8","cluster",artifact,"LIVE",true),
                proof("8","single","c".repeat(64),"LIVE",true), proof("8","single",artifact,"SIMULATED",true)));
        var copy = Codec.decode(Codec.encode(coverage), FidelityEvidence.Coverage.class);
        assertEquals(coverage, copy);
        assertTrue(copy.evaluate(artifact, scopes).stream().allMatch(r -> r.status().equals("UNVERIFIED")));
    }

    @Test void requireCounterexampleAndKeepVerifiedTypeWhenAddingAnother() {
        for (boolean negative : List.of(true, false)) {
            var coverage = new FidelityEvidence.Coverage(List.of("decimal", "uuid"),
                    List.of(proof("8", "single", artifact, "LIVE", negative)));
            var results = coverage.evaluate(artifact, scopes);
            assertEquals(negative ? "VERIFIED" : "UNVERIFIED", results.getFirst().status());
            if (!negative) assertEquals(List.of("NEGATIVE"), results.getFirst().missing());
            assertEquals(List.of("LIVE_REPORT"), results.getLast().missing());
        }
    }

    @Test void oldRouteWithoutTypeReportsStillDecodes() {
        var route = Codec.decode("{\"product\":\"x\",\"role\":\"SOURCE\",\"routeId\":\"sample\"}", BuildQualification.Route.class);
        assertNull(route.fidelity());
    }
}
