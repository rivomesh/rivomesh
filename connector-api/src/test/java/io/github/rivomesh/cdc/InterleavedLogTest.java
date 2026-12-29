package io.github.rivomesh.cdc;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import java.util.List;

class InterleavedLogTest {
    private static final String CHAIN="db2/fixture/chain1";
    private static final String TENANT="ob/fixture/tenant1";
    private static InterleavedLog<Integer,Long,String> open(String id){
        return new InterleavedLog<>(id,new InterleavedLog.Checkpoint<>(id,10,100L),5,40,8);
    }

    @Test void logChainResumePinsEarliestUnfinishedUnit(){
        var log=open(CHAIN);
        log.row(CHAIN,10,13,"a","delete");
        log.row(CHAIN,13,18,"b","update");
        var first=log.commit(CHAIN,18,19,"b",102L).orElseThrow();
        assertEquals(10,first.position().restart());
        assertThrows(IllegalArgumentException.class,()->new InterleavedLog<>(CHAIN,first.position(),11,40,8));
        assertThrows(IllegalArgumentException.class,()->new InterleavedLog<>("another",first.position(),5,40,8));
        log=new InterleavedLog<>(CHAIN,first.position(),5,40,8);
        log.row(CHAIN,10,13,"a","delete");
        log.row(CHAIN,13,18,"b","update");
        assertTrue(log.commit(CHAIN,18,19,"b",102L).isEmpty());
        log.row(CHAIN,19,20,"c","aborted");
        log.rollback(CHAIN,20,22,"c");
        var last=log.commit(CHAIN,22,23,"a",107L).orElseThrow();
        assertEquals(List.of("delete"),last.rows());
        assertEquals(23,last.position().restart());
    }

    @Test void tenantScopedCommitCrossesSnapshotAndPartitions(){
        var log=open(TENANT);
        log.row(TENANT,10,12,"tx","p2:before");
        log.row(TENANT,12,13,"base","snapshot");
        assertTrue(log.commit(TENANT,13,14,"base",100L).isEmpty());
        log.row(TENANT,14,15,"tx","p1:after");
        assertEquals(List.of("p2:before","p1:after"),log.commit(TENANT,15,19,"tx",101L).orElseThrow().rows());
        assertThrows(IllegalStateException.class,()->log.row("ob/fixture/tenant2",19,20,"tx","foreign"));
        assertThrows(IllegalStateException.class,()->open(TENANT).row(TENANT,11,12,"a","gap"));
    }

    @Test void partialRollbackSurvivesRestartAndDoesNotUndoOtherUnits(){
        for(String origin:List.of(CHAIN,TENANT)){
            var log=open(origin);
            for(int attempt=0;attempt<2;attempt++){
                log.savepoint(origin,10,11,"a","outer");
                log.savepoint(origin,11,12,"a","inner");
                log.row(origin,12,13,"a","discard");
                log.row(origin,13,14,"b","keep");
                var b=log.commit(origin,14,15,"b",101L);
                if(attempt==0){
                    assertEquals(10,b.orElseThrow().position().restart());
                    log=new InterleavedLog<>(origin,b.get().position(),5,40,8);
                }else assertTrue(b.isEmpty());
            }
            log.rollbackTo(origin,15,16,"a","outer");
            log.row(origin,16,17,"a","discard again");
            log.rollbackTo(origin,17,18,"a","outer");
            log.row(origin,18,19,"a","survives");
            assertEquals(List.of("survives"),log.commit(origin,19,20,"a",102L).orElseThrow().rows());
        }
    }

    @Test void invalidatedSavepointAndUnboundedMarksFailClosed(){
        var log=open(CHAIN);
        log.savepoint(CHAIN,10,11,"a","outer");
        log.savepoint(CHAIN,11,12,"a","inner");
        log.rollbackTo(CHAIN,12,13,"a","outer");
        assertThrows(IllegalStateException.class,()->log.rollbackTo(CHAIN,13,14,"a","inner"));
        var full=open(CHAIN);
        for(int i=10;i<18;i++)full.savepoint(CHAIN,i,i+1,"a","m"+i);
        assertThrows(IllegalStateException.class,()->full.row(CHAIN,18,19,"a","overflow"));
    }

    @Test void replayOrdersUnsignedLogCoordinatesAcrossBothWordBoundaries(){
        record Position(long high, long low) implements Comparable<Position> {
            public int compareTo(Position other){
                int order = Long.compareUnsigned(high, other.high);
                return order == 0 ? Long.compareUnsigned(low, other.low) : order;
            }
        }
        var a = new Position(Long.MAX_VALUE, Long.MAX_VALUE);
        var b = new Position(Long.MAX_VALUE, Long.MIN_VALUE);
        var c = new Position(Long.MAX_VALUE, -1);
        var d = new Position(Long.MIN_VALUE, 0);
        var end = new Position(Long.MIN_VALUE, 5);
        var start = new InterleavedLog.Checkpoint<>(CHAIN, a, a);
        var log = new InterleavedLog<Position, Position, String>(CHAIN, start, a, end, 4);
        log.row(CHAIN, a, b, "open", "delete");
        log.row(CHAIN, b, c, "short", "update");
        var checkpoint = log.commit(CHAIN, c, d, "short", c).orElseThrow().position();
        assertEquals(a, checkpoint.restart());
        assertThrows(IllegalArgumentException.class,
                () -> new InterleavedLog<>(CHAIN, checkpoint, b, end, 4));
        log = new InterleavedLog<>(CHAIN, checkpoint, a, end, 4);
        log.row(CHAIN, a, b, "open", "delete");
        log.row(CHAIN, b, c, "short", "update");
        assertTrue(log.commit(CHAIN, c, d, "short", c).isEmpty());
        assertEquals(List.of("delete"), log.commit(CHAIN, d, end, "open", d).orElseThrow().rows());
        assertEquals(end, log.checkpoint().restart());
    }
}
