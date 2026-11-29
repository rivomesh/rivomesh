package io.github.rivomesh;

import java.util.regex.Pattern;

/** Version admission for the CDB-root, archived LogMiner profile. */
final class OracleSourceVersions {
    private static final String PATCH = "[.][0-9]+";
    private static final Pattern REPORTED = Pattern.compile(
            "(?:19|21)(?:" + PATCH + "){4}|23[.]26(?:" + PATCH + "){3}");

    private OracleSourceVersions() {}

    static boolean supported(String reported) {
        return reported != null && REPORTED.matcher(reported).matches();
    }

    static boolean validExpectation(String expected) {
        return expected == null || isFamily(expected) || supported(expected);
    }

    static boolean matches(String expected, String reported) {
        if (!supported(reported)) return false;
        String selected = expected == null ? "23.26" : expected;
        return selected.equals(reported) || isFamily(selected) && reported.startsWith(selected + ".");
    }

    private static boolean isFamily(String version) {
        return version.equals("19") || version.equals("21") || version.equals("23.26");
    }
}
