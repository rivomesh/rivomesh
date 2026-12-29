package io.github.rivomesh.cdc;

import java.util.List;
import io.github.rivomesh.cdc.PartitionCommitBuffer.Event;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PartitionCommitBufferTest {
    @Test void slowPartitionAndSharedRecordReplay(){
        var b=new PartitionCommitBuffer<String>(10,new long[]{7,4},4,8);
        var record=List.of(new Event<>(10,"snapshot"),new Event<>(12,"a"),new Event<>(15,"delete"));
        b.accept(1,4,record);
        b.accept(1,5,List.of(Event.resolved(17)));
        assertNull(b.poll());
        b.accept(0,7,List.of(new Event<>(12,"b"),Event.resolved(12)));
        assertNull(b.poll());
        b.accept(0,8,List.of(Event.resolved(16)));
        var first=b.poll();
        assertEquals(List.of("b","a"),first.rows());
        assertArrayEquals(new long[]{9,4},first.resume());
        var restart=new PartitionCommitBuffer<String>(first.position(),first.resume(),4,8);
        restart.accept(1,4,record);
        restart.accept(1,5,List.of(Event.resolved(17)));
        restart.accept(0,9,List.of(Event.resolved(18)));
        assertEquals(List.of("delete"),restart.poll().rows());
        assertNull(restart.poll());
    }
    @Test void rejectLateDataGapsAndOversize(){
        var b=new PartitionCommitBuffer<String>(1,new long[]{1},1,2);
        b.accept(0,1,List.of(Event.resolved(10)));
        assertThrows(IllegalStateException.class,()->b.accept(0,2,List.of(new Event<>(9,"late"))));
        var gap=new PartitionCommitBuffer<String>(1,new long[]{1},1,2);
        assertThrows(IllegalStateException.class,()->gap.accept(0,2,List.of(Event.resolved(20))));
        var big=new PartitionCommitBuffer<String>(1,new long[]{1},1,2);
        assertThrows(IllegalStateException.class,()->big.accept(0,1,List.of(new Event<>(2,"a"),new Event<>(2,"b"))));
    }
}
