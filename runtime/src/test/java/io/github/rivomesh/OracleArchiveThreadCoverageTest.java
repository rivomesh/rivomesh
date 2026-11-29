package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OracleArchiveThreadCoverageTest {
    private static OracleArchiveWindow.ThreadCoverage window(){
        return new OracleArchiveWindow.ThreadCoverage(scn(100),scn(180),List.of(1,2),true);
    }

    @Test void waitsForEveryRequiredThreadAndIgnoresEquivalentArchiveCopies(){
        var coverage=window();
        accept(coverage,1,9,90,140,"thread-1-seq-9");
        accept(coverage,1,9,90,140,"thread-1-seq-9-copy");
        accept(coverage,2,40,80,135,"thread-2-seq-40");
        accept(coverage,1,10,140,200,"thread-1-seq-10");
        assertTrue(coverage.complete(1));
        assertFalse(coverage.complete(2));
        assertGap(coverage::verifiedFiles);
        accept(coverage,2,41,135,180,"thread-2-seq-41");
        assertEquals(List.of("thread-1-seq-9","thread-2-seq-40","thread-1-seq-10","thread-2-seq-41"),
                coverage.verifiedFiles());
    }

    @Test void anotherThreadCannotCoverAMissingIntervalOrSequence(){
        var interval=window();
        accept(interval,1,9,90,201,"thread-1-full");
        accept(interval,2,40,88,123,"thread-2-seq-40");
        assertGap(()->accept(interval,2,41,124,180,"thread-2-scn-gap"));

        var sequence=window();
        accept(sequence,2,40,88,123,"thread-2-seq-40");
        assertGap(()->accept(sequence,2,42,123,180,"thread-2-sequence-gap"));
    }

    @Test void refusesUnknownThreadsAndAcceptsLargeScnsWithoutTruncation(){
        var coverage=new OracleArchiveWindow.ThreadCoverage(
                OracleArchiveWindow.scn("18346744073709551615"),
                OracleArchiveWindow.scn("18346744073709551617"),List.of(1,2),false);
        assertThrows(IllegalArgumentException.class,()->accept(coverage,3,1,100,180,"unrelated"));
        for(int thread:List.of(1,2)){
            coverage.accept(thread,scn(6),OracleArchiveWindow.scn("18346744073709551614"),
                    OracleArchiveWindow.scn("18346744073709551617"),null);
        }
        assertEquals(List.of(),coverage.verifiedFiles());
    }

    private static void assertGap(org.junit.jupiter.api.function.Executable action){
        assertEquals("ORACLE_ARCHIVE_LOG_GAP",assertThrows(IllegalStateException.class,action).getMessage());
    }

    private static void accept(OracleArchiveWindow.ThreadCoverage coverage,int thread,long sequence,
                               long first,long next,String file){
        coverage.accept(thread,scn(sequence),scn(first),scn(next),file);
    }

    private static BigInteger scn(long value){return BigInteger.valueOf(value);}
}
