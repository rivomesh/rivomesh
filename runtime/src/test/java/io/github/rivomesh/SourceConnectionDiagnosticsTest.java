package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SourceConnectionDiagnosticsTest {
    @Test void reportsSqlServerPortsWithoutLeakingJdbcOptionsOrInventingNamedInstancePorts() {
        assertEquals(List.of(new SourceConnectionDiagnostics.Endpoint("sql-preview",1434,null,"SQL")),
                SourceConnectionDiagnostics.parse("jdbc:sqlserver://sql-preview:1434;databaseName=db;password=hidden","SQL"));
        assertEquals(List.of(new SourceConnectionDiagnostics.Endpoint("sql-preview",1433,null,"SQL")),
                SourceConnectionDiagnostics.parse("jdbc:sqlserver://sql-preview;databaseName=db","SQL"));
        assertEquals(List.of(new SourceConnectionDiagnostics.Endpoint("sql-preview",null,"REPORTING","SQL")),
                SourceConnectionDiagnostics.parse("jdbc:sqlserver://sql-preview\\REPORTING;databaseName=db","SQL"));
        assertEquals(List.of(new SourceConnectionDiagnostics.Endpoint("sql-preview",null,null,"SQL")),
                SourceConnectionDiagnostics.parse("jdbc:sqlserver://sql-preview;instanceName=REPORTING;databaseName=db","SQL"));
    }

    @Test void reportsExplicitMultiHostPortsWithoutUrlCredentials() {
        assertEquals(List.of(new SourceConnectionDiagnostics.Endpoint("first",8000,null,"SQL"),
                        new SourceConnectionDiagnostics.Endpoint("second",8001,null,"SQL")),
                SourceConnectionDiagnostics.parse("jdbc:postgresql://first:8000,second:8001/db?password=hidden","SQL"));
        assertTrue(SourceConnectionDiagnostics.parse("https://user:secret@example.test:9000/path",null).isEmpty());
    }
}
