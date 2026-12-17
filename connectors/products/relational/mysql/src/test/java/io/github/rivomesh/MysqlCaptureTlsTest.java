package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MysqlCaptureTlsTest {
    @Test void onlyManagedPinsUseTheWorkerTrustStoreAndRequireEndpointVerification() {
        String id = "11111111-1111-4111-8111-111111111111";
        String option = "trustCertificateKeyStoreUrl=";
        String reference = "rivomesh://files/"+id;
        String pinned = option+reference+"@2";
        for (String query : List.of(pinned,"sslMode=VERIFY_IDENTITY&"+pinned,"rivomeshCa="+id+"@2",
                option+"rivomesh%3A%2F%2Ffiles%2F"+id+"%402"))
            assertEquals("VERIFY_IDENTITY",MysqlCaptureTls.mode(query));
        for (String query : List.of(option+"/tmp/ca",option+"file:/tmp/ca",option+"https://example.test/ca",
                option+reference,option+reference+"@0",option+reference+"@latest",option+reference+"@1/../cert",
                pinned+"&"+pinned,pinned+"&rivomeshCa="+id+"@2",pinned+"&sslMode=DISABLED",
                pinned+"&sslMode=VERIFY_CA",pinned+"&useSSL=false",pinned+"&trustCertificateKeyStorePassword=bad",
                pinned+"&fallbackToSystemTrustStore=true",pinned+"&clientCertificateKeyStoreUrl=/tmp/id"))
            assertThrows(IllegalArgumentException.class,()->MysqlCaptureTls.mode(query),query);
        assertEquals("PREFERRED",MysqlCaptureTls.mode("sslMode=PREFERRED"));
        assertNull(MysqlCaptureTls.mode("connectTimeout=100"));
    }
}
