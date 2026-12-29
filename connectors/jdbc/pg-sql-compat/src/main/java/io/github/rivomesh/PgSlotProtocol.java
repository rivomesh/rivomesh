package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;

/** A batch must contain exactly one complete transaction from the pinned relation. */
public interface PgSlotProtocol {
    record Frame(long lsn,String xid,String data) {}
    String route();
    String plugin();
    String headFunction();
    String confirmedColumn();
    boolean binary();
    default boolean supportsOid(String oid){return "23".equals(oid)||"1043".equals(oid);}
    List<Change> decode(TableSchema table,List<Frame> frames) throws Exception;

    static void require(boolean value) {
        if(!value)throw new IllegalStateException("LOGICAL_SLOT_RECORD_UNSUPPORTED");
    }

    static Change change(TableSchema table,Change.Operation op,List<Cell> before,List<Cell> after){
        require((before==null)==(op==Change.Operation.INSERT) && (after==null)==(op==Change.Operation.DELETE));
        Change c=new Change();
        c.tableId=table.id;
        c.operation=op;
        c.before=before;
        c.after=after;
        return c;
    }
}
