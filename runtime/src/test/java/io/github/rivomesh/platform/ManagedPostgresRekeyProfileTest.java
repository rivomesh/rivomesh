package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

final class ManagedPostgresRekeyProfileTest {
    private static final String TASK = "hash-rekey";
    private static final String URL = "jdbc:postgresql://pg-db.example:5432/rekey_target?sslmode=verify-full";
    private static final ManagedPostgresRekeyProfile.Selection OWNER = new ManagedPostgresRekeyProfile.Selection("rekey_owner","REKEY_PG");
    private static final Map<String,List<String>> GRANTS = Map.of(TASK,List.of("REKEY_PG","REKEY_SOURCE"));
    private static final Map<String,String> CREDENTIALS = Map.of("REKEY_PG","fixture-pg-password","REKEY_SOURCE","fixture-source-password");

    @Test void maintenanceInheritsExactAuthorityAtTheApprovedDatabaseEndpoint() throws Exception {
        var bound = bind(document(URL), document(URL).replace("tenant_id","customer_id"),GRANTS,CREDENTIALS);
        assertEquals("jdbc:postgresql://pg-db.example:5432/postgres?sslmode=verify-full",bound.maintenanceUrl());
        assertEquals(OWNER,bound.selection());
    }

    @Test void noCredentialGrantOrRawSecretCanAuthorizeNativeWork() {
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL),null,CREDENTIALS));
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL),GRANTS,Map.of("REKEY_SOURCE","source")));
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL).replace("${REKEY_PG}","literal"),document(URL),GRANTS,CREDENTIALS));
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL).replace("${REKEY_PG}","${REKEY_SOURCE}"),GRANTS,CREDENTIALS));
    }

    @Test void grantsAndAuthorityCannotDriftAcrossCandidateRecoveries() {
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL.replace("pg-db.example","new-db.example")),GRANTS,CREDENTIALS));
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL).replace("rekey_owner","other"),GRANTS,CREDENTIALS));
        assertThrows(IllegalArgumentException.class, () -> bind(document(URL),document(URL),Map.of(TASK,List.of("REKEY_SOURCE")),CREDENTIALS));
    }

    @Test void JDBCOptionsCannotMoveCredentialsToAnAlternateEndpoint() {
        for (String url : List.of("jdbc:postgresql://user@pg-db.example:5432/rekey_target?sslmode=verify-full",
                URL+"&user=reader", URL+"&password=literal", URL+"&socketFactory=unsafe", URL+"&host=other",
                URL.replace("verify-full","disable"), URL.replace("pg-db.example","a.example,b.example"),
                URL.replace("rekey_target", "%70ostgres"))) {
            assertThrows(IllegalArgumentException.class, () -> bind(document(url),document(url),GRANTS,CREDENTIALS),url);
        }
    }

    private static ManagedPostgresRekeyProfile.Bound bind(String original, String candidate, Map<String,List<String>> grants,
                                                           Map<String,String> values) throws Exception {
        return ManagedPostgresRekeyProfile.bind(TASK,original,candidate,OWNER,grants,values);
    }

    private static String document(String url) {
        return """
                {"formatVersion":1,"pipelineId":"hash-rekey","source":{"type":"MYSQL","password":"${REKEY_SOURCE}"},
                 "journal":{"mode":"EXTERNAL","product":"POSTGRESQL","url":"%s","username":"rekey_owner","password":"${REKEY_PG}"},
                 "targets":[{"product":"POSTGRESQL","url":"%s","username":"rekey_owner","password":"${REKEY_PG}",
                             "tableRoutes":[{"shardKey":"tenant_id"}]}]}
                """.formatted(url,url);
    }
}
