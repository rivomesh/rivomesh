package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OracleTcpsAddressTest {
    private static final String PREFIX = "jdbc:oracle:thin:@tcps://";
    private static final String IDENTITY_OPTIONS = "?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false";

    @Test
    void acceptsSingleDnsHostWithExplicitIdentityChecks() {
        assertTrue(OracleTcpsAddress.isValid(PREFIX + "adb-free:1521/MYATP_low" + IDENTITY_OPTIONS));
        assertTrue(OracleTcpsAddress.isValid(PREFIX + "ADB.Example:65535/service.example" + IDENTITY_OPTIONS));
    }

    @Test
    void onlyNormalizesTheShortSecureRegistryForm() {
        String plain = PREFIX + "db.example:2484/FREEPDB1";
        assertEquals(plain + IDENTITY_OPTIONS, OracleTcpsAddress.withRequiredIdentity(plain));
        assertEquals(plain + IDENTITY_OPTIONS, OracleTcpsAddress.withRequiredIdentity(plain + IDENTITY_OPTIONS));
        for (String raw : List.of(plain + "?ssl_server_dn_match=false", plain + "?wallet_location=/private",
                PREFIX + "127.0.0.1:2484/FREEPDB1", "jdbc:oracle:thin:@db.example:1521:FREE")) {
            assertEquals(raw, OracleTcpsAddress.withRequiredIdentity(raw));
        }
    }

    @Test
    void rejectsOtherOracleAddressFormsAndInvalidAuthorities() {
        assertFalse(OracleTcpsAddress.isValid(null));
        for (String url : List.of(
                "jdbc:oracle:thin:@//adb-free:1521/FREEPDB1",
                "jdbc:oracle:thin:@adb-free:1521:FREE",
                "jdbc:oracle:thin:@myatp_low_tls",
                "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb-free)))",
                "jdbc:oracle:thin:@tcp://adb-free:1521/service" + IDENTITY_OPTIONS,
                PREFIX + "adb-free/service" + IDENTITY_OPTIONS,
                PREFIX + "adb-free:0/service" + IDENTITY_OPTIONS,
                PREFIX + "adb-free:65536/service" + IDENTITY_OPTIONS,
                PREFIX + "adb-free:00001/service" + IDENTITY_OPTIONS,
                PREFIX + "bad-.example:1521/service" + IDENTITY_OPTIONS,
                PREFIX + "a".repeat(64) + ":1521/service" + IDENTITY_OPTIONS,
                PREFIX + "a".repeat(63) + ("." + "b".repeat(63)).repeat(3) + ":1521/service" + IDENTITY_OPTIONS,
                PREFIX + "127.0.0.1:1521/service" + IDENTITY_OPTIONS,
                PREFIX + "[::1]:1521/service" + IDENTITY_OPTIONS,
                PREFIX + "adb-free,other:1521/service" + IDENTITY_OPTIONS,
                PREFIX + "user:password@adb-free:1521/service" + IDENTITY_OPTIONS)) {
            assertFalse(OracleTcpsAddress.isValid(url), url);
        }
    }

    @Test
    void rejectsIdentityOverridesSecretsAndAlternateRoutingOptions() {
        String endpoint = PREFIX + "adb-free:1521/service";
        for (String url : List.of(
                endpoint,
                endpoint + "?ssl_server_dn_match=true",
                endpoint + IDENTITY_OPTIONS.replace("=true", "=false"),
                endpoint + IDENTITY_OPTIONS.replace("=false", "=true"),
                endpoint + IDENTITY_OPTIONS + "&ssl_server_dn_match=false",
                endpoint + IDENTITY_OPTIONS + "&password=example",
                endpoint + IDENTITY_OPTIONS + "&wallet_location=/path",
                endpoint + IDENTITY_OPTIONS + "&https_proxy=other",
                endpoint + IDENTITY_OPTIONS + "#fragment",
                endpoint + "/server" + IDENTITY_OPTIONS,
                endpoint + "%2fother" + IDENTITY_OPTIONS,
                endpoint + IDENTITY_OPTIONS + "\n")) {
            assertFalse(OracleTcpsAddress.isValid(url), url);
        }
    }
}
