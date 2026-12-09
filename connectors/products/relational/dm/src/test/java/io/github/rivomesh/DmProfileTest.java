package io.github.rivomesh;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DmProfileTest {
    @Test void nativeInstanceAndDurableCommitAreRequired(){
        DmConnectionProfile.validate(1,1,0,1,"IMMEDIATE,WAIT");DmConnectionProfile.validate(1,1,0,1,"BATCH, WAIT");
        assertThrows(IllegalArgumentException.class,()->DmConnectionProfile.validate(0,1,0,1,"IMMEDIATE,WAIT"));
        assertThrows(IllegalArgumentException.class,()->DmConnectionProfile.validate(1,0,0,1,"IMMEDIATE,WAIT"));
        assertThrows(IllegalArgumentException.class,()->DmConnectionProfile.validate(1,1,2,1,"IMMEDIATE,WAIT"));
        assertThrows(IllegalArgumentException.class,()->DmConnectionProfile.validate(1,1,0,0,"IMMEDIATE,WAIT"));
        for(String option:new String[]{"IMMEDIATE,NOWAIT","IMMEDIATE,NOTIFY",null})assertThrows(IllegalArgumentException.class,()->DmConnectionProfile.validate(1,1,0,1,option));
    }
}
