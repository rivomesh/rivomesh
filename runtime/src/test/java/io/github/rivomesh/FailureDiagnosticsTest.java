package io.github.rivomesh;

import java.io.*;
import java.sql.SQLException;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class FailureDiagnosticsTest {
    @Test void sourceLoginFailuresUseStructuredDriverCodes() {
        SQLException sql = new SQLException("private Oracle login detail", "72000", 1017);
        var failure = new PipelineFailure(Phase.SOURCE_CONNECT, sql);
        assertEquals("SOURCE_AUTHENTICATION_FAILED", PipelineEngine.sourceErrorCode(failure, Phase.SOURCE_CONNECT, "ORACLE"));
        assertEquals("SOURCE_CONNECT", PipelineEngine.sourceErrorCode(failure, Phase.SOURCE_CONNECT, "MYSQL"));
        assertEquals("SOURCE_CONNECT", PipelineEngine.sourceErrorCode(failure, Phase.SOURCE_READ, "ORACLE"));
        SQLException pg = new SQLException("private PostgreSQL login detail", "28P01");
        assertEquals("SOURCE_AUTHENTICATION_FAILED", PipelineEngine.sourceErrorCode(pg, Phase.SOURCE_CONNECT, "POSTGRESQL"));
        SQLException network = new SQLException("private network detail", "08006");
        assertEquals("SOURCE_FAILED", PipelineEngine.sourceErrorCode(network, Phase.SOURCE_CONNECT, "POSTGRESQL"));
    }

    @Test void sqlDiagnosticsExposeOnlyStructuredCodesNotMessages()throws Exception{
        PrintStream original=System.err;ByteArrayOutputStream output=new ByteArrayOutputStream();try{System.setErr(new PrintStream(output,true,"UTF-8"));FailureDiagnostics.targetPaused("target","SAFE_CODE",new SQLException("password=private-row-and-password","42000",1105));FailureDiagnostics.targetRetrying("target","SAFE_CODE",new SQLException("second-private-payload","unsafe-private-state",1));}finally{System.setErr(original);}String text=output.toString("UTF-8");assertTrue(text.contains("sqlstate=42000 vendor=1105"));assertTrue(text.contains("sqlstate=UNKNOWN vendor=1"));assertFalse(text.contains("private"));assertFalse(text.contains("password="));
    }
}
