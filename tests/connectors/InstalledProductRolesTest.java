package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class InstalledProductRolesTest {
    @Test void consoleRecognizesInstalledTargetsIncludingLegacyJdbcWriters() {
        for (var row : AdapterCatalog.consoleEntries()) {
            if (!"SINK".equals(row.get("role")) || "PLANNED".equals(row.get("status"))
                    || row.containsKey("providerProblem")) continue;
            assertEquals(Boolean.TRUE, row.get("registered"), () -> "Missing sink " + row.get("id"));
        }
    }
}
