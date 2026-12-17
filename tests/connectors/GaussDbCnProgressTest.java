package io.github.rivomesh;

import io.github.rivomesh.GaussDbCnDecoding.BoundaryFailure;
import io.github.rivomesh.GaussDbCnDecoding.Commit;
import java.util.List;
import java.util.Map;
import static java.util.concurrent.TimeUnit.SECONDS;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class GaussDbCnProgressTest {
    @Test void firstObservationNewNodesAndRewindsCannotExtendProof() {
        var wait = new GaussDbCnProgress.ProofWait(0,true);
        assertFalse(wait.due(SECONDS.toNanos(59)));
        assertTrue(wait.due(SECONDS.toNanos(60)));
        wait.sample(SECONDS.toNanos(60),Map.of("a",120L));
        wait.sample(SECONDS.toNanos(120),Map.of("a",110L,"b",900L));
        wait.sample(SECONDS.toNanos(179),Map.of("a",120L));
        assertEquals(0,wait.advances());
        assertTrue(wait.expired(SECONDS.toNanos(180)));
    }

    @Test void onlySameNodeForwardProgressExtendsWaitAndSilenceExpires() {
        var wait = new GaussDbCnProgress.ProofWait(0,true);
        wait.sample(SECONDS.toNanos(60),Map.of("a",Long.MAX_VALUE-1));
        wait.sample(SECONDS.toNanos(120),Map.of("a",Long.MIN_VALUE));
        wait.sample(SECONDS.toNanos(180),Map.of());
        wait.sample(SECONDS.toNanos(240),Map.of("a",Long.MIN_VALUE));
        assertEquals(1,wait.advances());
        assertFalse(wait.expired(SECONDS.toNanos(299)));
        assertTrue(wait.expired(SECONDS.toNanos(300)));
    }

    @Test void advancingReadersCannotExtendBeyondFifteenMinutes() {
        var wait = new GaussDbCnProgress.ProofWait(0,true);
        for(long i=60;i<900;i+=60){
            assertFalse(wait.expired(SECONDS.toNanos(i)));
            wait.sample(SECONDS.toNanos(i),Map.of("dn",i));
        }
        assertTrue(wait.expired(SECONDS.toNanos(900)));
        assertEquals(13,wait.advances());
    }

    @Test void automaticProofRetainsAnAdvancingStreamButHasAnIdleAndAnAbsoluteLimit() {
        var wait = new GaussDbCnProgress.ProofWait(0,false);
        for(long i=60;i<2700;i+=60){
            assertFalse(wait.expired(SECONDS.toNanos(i)));
            wait.sample(SECONDS.toNanos(i),Map.of("dn",i));
        }
        assertTrue(wait.expired(SECONDS.toNanos(2700)));
        var stalled = new GaussDbCnProgress.ProofWait(0,false);
        stalled.sample(SECONDS.toNanos(60),Map.of("a",1L));
        stalled.sample(SECONDS.toNanos(120),Map.of("a",1L));
        assertTrue(stalled.expired(SECONDS.toNanos(180)));
    }

    @Test void walDistanceIsUnsignedAndRejectsMissingOrInvertedSamples() {
        assertEquals("32",GaussDbCnSlots.walDistance("885/FFFFFFF0","886/10"));
        assertNull(GaussDbCnSlots.walDistance("886/10","885/FFFFFFF0"));
        assertNull(GaussDbCnSlots.walDistance("0/0","886/10"));
        assertNull(GaussDbCnSlots.walDistance("885/10",null));
    }

    private static Commit empty(long csn) { return new Commit("7",csn,List.of(),null); }
    private static BoundaryFailure nested() { return new BoundaryFailure(168,158,153,0,0,0); }

    @Test void coalescesOnlyFinishedTransactionsAndNeverUsesHeartbeatPosition() {
        var p = new GaussDbCnProgress();
        assertNull(p.select(null,false,100,null,0));
        assertNull(p.select(empty(100),false,100,null,0));
        assertNull(p.select(empty(101),false,100,null,1));
        assertNull(p.select(empty(102),false,100,null,2));
        long now = GaussDbCnProgress.FLUSH_NANOS + 1;
        assertNull(p.select(null,true,100,null,now));
        assertEquals(102,p.select(null,false,100,null,now).csn());
        assertNull(p.select(null,false,102,null,now+1));
    }

    @Test void exclusiveRestartOnlyCoalescesAfterConfirmedApproval() {
        String digest = "a".repeat(64);
        assertFalse(GaussDbCdcSource.verifiedApproval(empty(99),100,digest,true));
        assertFalse(GaussDbCdcSource.verifiedApproval(empty(101),100,digest,false));
        assertThrows(IllegalStateException.class,() -> GaussDbCdcSource.verifiedApproval(empty(100),100,digest,true));
        var p = new GaussDbCnProgress();
        var next = empty(101);
        String pending = GaussDbCdcSource.verifiedApproval(next,100,digest,true) ? null : digest;
        assertNull(p.select(next,false,100,pending,0));
        assertEquals(next,p.select(null,false,100,pending,GaussDbCnProgress.FLUSH_NANOS));
    }

    @Test void denseEmptyRunFlushesOnTimeAndNeverMasksDataOrDdl() {
        var p = new GaussDbCnProgress();
        for (int i=1;i<=256;i++) assertNull(p.select(empty(i),false,0,null,i));
        long deadline = SECONDS.toNanos(1)+1;
        assertNull(p.select(null,false,0,null,deadline-1));
        assertNull(p.select(null,true,0,null,deadline));
        assertEquals(256,p.select(null,false,0,null,deadline).csn());
        var change = new GaussDbSqlDecoding.Change("app.orders","INSERT",List.of(),List.of());
        for (var boundary : List.of(new Commit("8",900,List.of(change),null),
                new Commit("9",900,List.of(),new GaussDbSqlDecoding.DdlCommit("9",900,List.of(),false)))) {
            for (int i=257;i<900;i++) assertNull(p.select(empty(i),false,256,null,deadline+i));
            assertSame(boundary,p.select(boundary,false,256,null,deadline+900));
            assertNull(p.select(null,false,900,null,deadline+GaussDbCnProgress.FLUSH_NANOS));
        }
    }

    @Test void denseReplayRequiresEveryEmptyBoundaryEvenPastTheNormalBatch() {
        var p = new GaussDbCnProgress();
        for(int i=1;i<=800;i++) assertNull(p.select(empty(i),false,0,null,i));
        var failure = new BoundaryFailure(802,801,800,0,0,0);
        assertTrue(p.retry(failure,0,null,801));
        for(int i=1;i<800;i++) assertTrue(p.verifying(0,empty(i),0,802+i));
        assertSame(failure,assertThrows(BoundaryFailure.class,()->p.verifying(0,empty(801),0,2000)));
    }

    @Test void boundedBatchAndApprovedDdlBoundary() {
        var p = new GaussDbCnProgress();
        for (int i=1; i<GaussDbCnProgress.LIMIT; i++) assertNull(p.select(empty(i),false,0,null,i));
        int limit = GaussDbCnProgress.LIMIT;
        assertEquals(limit,p.select(empty(limit),false,0,null,limit).csn());
        assertNull(p.select(empty(limit+1),false,limit,"digest",0));
        assertNull(p.select(null,false,limit,"digest",Long.MAX_VALUE));
        assertEquals(limit,p.select(empty(limit),false,limit,"digest",1).csn());
    }

    @Test void oneReopenMustProveBufferedPrefixInterruptedCommitAndNextBegin() {
        var p = new GaussDbCnProgress();
        assertNull(p.select(empty(153),false,111,null,0));
        assertTrue(p.retry(nested(),111,null,1));
        assertTrue(p.verifying(0,empty(111),111,2));
        assertTrue(p.verifying(153,null,111,3));
        assertTrue(p.verifying(0,empty(153),111,4));
        assertTrue(p.verifying(158,null,111,5));
        assertTrue(p.verifying(0,empty(158),111,6));
        assertTrue(p.verifying(168,null,111,7));
        assertFalse(p.verifying(0,empty(168),111,8));
        assertFalse(p.retry(nested(),111,null,9));
        var later = new BoundaryFailure(190,180,168,0,0,0);
        assertFalse(p.retry(later,158,null,10));
        assertTrue(p.retry(later,168,null,11));
        assertFalse(p.retry(later,168,null,12));
        assertSame(later,p.pendingProof());
    }

    @Test void replayDistinguishesSlotReleaseFromScanTimeoutAndBoundaryMismatch() {
        for (String reason : List.of("SLOT_BUSY","REOPEN","READ","FRAME","TIMEOUT","MISMATCH")) {
            var p = new GaussDbCnProgress();
            var original = nested();
            assertTrue(p.retry(original,111,null,0));
            var phase = io.github.rivomesh.cdc.PipelineFailure.Phase.SOURCE_DECODE;
            if (reason.equals("SLOT_BUSY")) {
                p.replayError(new IllegalStateException(new GaussDbCnSlots.DnBusy()),true);
            } else if (reason.equals("REOPEN")) {
                p.replayError(new java.sql.SQLException("secret","08006"),true);
            } else {
                long now = SECONDS.toNanos(800);
                p.reopened(now);
                assertTrue(p.verifying(0,null,111,now));
                if (reason.equals("READ")) p.replayError(new java.sql.SQLException("secret"),false);
                else if (reason.equals("FRAME")) p.replayError(new io.github.rivomesh.cdc.PipelineFailure(phase,nested()),false);
                else {
                    var failure = assertThrows(BoundaryFailure.class,()->p.verifying(0,empty(159),111,
                            reason.equals("TIMEOUT") ? now+SECONDS.toNanos(601) : now+1));
                    assertSame(original,p.replayError(new io.github.rivomesh.cdc.PipelineFailure(phase,failure),false));
                }
            }
            var fields = (Map<?,?>) original.contextValue();
            assertEquals(reason,fields.get("replayFailure"));
            assertEquals("158",fields.get("currentCsn"));
            assertFalse(fields.toString().contains("secret"));
        }
    }

    @Test void replayWaitOnlyExtendsForNewReaderHighsAndRemainsBounded() {
        var p = new GaussDbCnProgress();
        var original = nested();
        assertTrue(p.retry(original,111,null,0));
        assertFalse(p.replaySampleDue(SECONDS.toNanos(59)));
        for (long seconds=60; seconds<2700; seconds+=60) {
            long now = SECONDS.toNanos(seconds);
            assertTrue(p.replaySampleDue(now));
            p.sampleReplay(now,Map.of("a",seconds));
            assertTrue(p.verifying(0,null,111,now));
            assertSame(original,p.pendingProof());
        }
        assertSame(original,assertThrows(BoundaryFailure.class,
                () -> p.verifying(0,null,111,SECONDS.toNanos(2700))));
    }

    @Test void regressionNewNodeAndLateSamplesCannotReviveExpiredReplay() {
        var p = new GaussDbCnProgress();
        var original = nested();
        p.retry(original,111,null,0);
        p.sampleReplay(SECONDS.toNanos(60),Map.of("a",100L));
        p.sampleReplay(SECONDS.toNanos(120),Map.of("a",50L,"b",500L));
        p.sampleReplay(SECONDS.toNanos(180),Map.of("a",100L));
        p.sampleReplay(SECONDS.toNanos(600),Map.of("a",101L));
        assertSame(original,assertThrows(BoundaryFailure.class,
                () -> p.verifying(0,null,111,SECONDS.toNanos(600))));
    }

    @Test void changedOrMissingReplayBoundaryAndExpiredProofStop() {
        for (int scenario=0;scenario<5;scenario++) {
            var p = new GaussDbCnProgress();
            var original = nested();
            p.select(empty(153),false,111,null,0);
            p.retry(original,111,null,1);
            int n=scenario;
            assertSame(original, assertThrows(BoundaryFailure.class,()->{
                if(n==0)p.verifying(158,null,111,2);
                if(n==1)p.verifying(0,null,111,1+GaussDbCnProgress.REPLAY_IDLE_NANOS);
                p.verifying(0,empty(153),111,3);
                if(n==2)p.verifying(0,empty(160),111,4);
                if(n==3)p.verifying(0,new Commit("8",158,List.of(new GaussDbSqlDecoding.Change(
                        "app.t","DELETE",List.of(),List.of())),null),111,4);
                p.verifying(0,empty(158),111,5);
                p.verifying(169,null,111,6);
            }));
        }
    }

    @Test void noRetryForRowsDdlRegressionOrApprovedReplay() {
        for (var e:List.of(new BoundaryFailure(168,158,153,0,1,0),new BoundaryFailure(168,158,153,0,0,1),
                new BoundaryFailure(158,158,153,0,0,0),new BoundaryFailure(153,0,158,0,0,0),
                new BoundaryFailure(158,111,110,0,0,0)))
            assertFalse(new GaussDbCnProgress().retry(e,111,null,0));
        assertFalse(new GaussDbCnProgress().retry(nested(),111,"approval",0));
    }

    @Test void receiverFanoutTracksEachTopologyIndependentlyOfDecoderConcurrency() {
        assertEquals(1,GaussDbCnSlots.receiverCount(1));
        assertEquals(3,GaussDbCnSlots.receiverCount(3));
        assertEquals(20,GaussDbCnSlots.receiverCount(24));
        assertThrows(IllegalArgumentException.class,()->GaussDbCnSlots.receiverCount(0));
        assertEquals(2,GaussDbCnSlots.decoderCount(null));
        assertEquals(4,GaussDbCnSlots.decoderCount("4"));
        assertEquals(20,GaussDbCnSlots.decoderCount("20"));
        for (String invalid : List.of("1","21","-1","4.0",""))
            assertThrows(IllegalArgumentException.class,()->GaussDbCnSlots.decoderCount(invalid));
    }
}
