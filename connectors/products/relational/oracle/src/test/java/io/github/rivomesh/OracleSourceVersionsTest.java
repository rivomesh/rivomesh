package io.github.rivomesh;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;

class OracleSourceVersionsTest {
    @Test void acceptsExplicitFamiliesAndExactPatches() {
        assertTrue(OracleSourceVersions.matches("19", "19.19.0.0.0"));
        assertTrue(OracleSourceVersions.matches("21", "21.3.0.0.0"));
        assertTrue(OracleSourceVersions.matches("21.3.0.0.0", "21.3.0.0.0"));
        assertFalse(OracleSourceVersions.matches("21.3.0.0.0", "21.4.0.0.0"));
    }

    @Test void retainsTheDefaultAndRefusesUnadmittedFamilies() {
        assertTrue(OracleSourceVersions.matches(null, "23.26.4.0.0"));
        assertFalse(OracleSourceVersions.matches(null, "19.19.0.0.0"));
        assertFalse(OracleSourceVersions.matches(null, "21.3.0.0.0"));
        assertFalse(OracleSourceVersions.supported("18.0.0.0.0"));
        assertFalse(OracleSourceVersions.supported("23.0.0.0.0"));
        assertFalse(OracleSourceVersions.validExpectation("21.3"));
    }
}
