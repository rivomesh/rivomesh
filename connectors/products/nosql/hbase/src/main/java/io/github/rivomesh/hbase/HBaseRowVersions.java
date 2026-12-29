package io.github.rivomesh.hbase;

import io.github.rivomesh.cdc.*;
import java.util.*;

/** Immutable primary-key versions. A transaction becomes visible only at its coordinator seal. */
final class HBaseRowVersions {
    private HBaseRowVersions(){}
    record Version(String table,String key,String operation,List<Cell> row,String event) {}

    static String key(TableSchema table,List<Cell> row){
        if(row==null || row.size()!=table.columns.size() || table.primaryKey.isEmpty())
            throw new IllegalArgumentException("HBASE_TARGET_ROW_INVALID");
        var values=new ArrayList<String>();
        for(String name:table.primaryKey){
            int index=0;
            while(index<table.columns.size() && !name.equals(table.columns.get(index).name))index++;
            if(index==table.columns.size() || !row.get(index).present || row.get(index).value==null)
                throw new IllegalArgumentException("HBASE_TARGET_PRIMARY_KEY_REQUIRED");
            values.add(row.get(index).value);
        }
        return Codec.sha256(Codec.encode(values));
    }

    static List<Version> project(SourceTransaction tx,Map<String,TableSchema> tables){
        tx.validate();
        if(tx.kind!=SourceTransaction.Kind.DATA && tx.kind!=SourceTransaction.Kind.BARRIER)
            throw new IllegalArgumentException("HBASE_TARGET_OPERATION_UNSUPPORTED");
        List<Version> versions=new ArrayList<>();
        for(var change:tx.changes){
            if(change.operation==Change.Operation.BARRIER)continue;
            var table=tables.get(change.tableId);
            if(table==null || table.version!=change.schemaVersion)
                throw new IllegalStateException("HBASE_TARGET_SCHEMA_CHANGED");
            switch(change.operation){
                case INSERT,UPDATE,DELETE -> {}
                default -> throw new IllegalArgumentException("HBASE_TARGET_OPERATION_UNSUPPORTED");
            }
            String old=change.operation==Change.Operation.INSERT?null:key(table,change.before);
            String next=change.operation==Change.Operation.DELETE?null:key(table,change.after);
            if(old!=null && !old.equals(next))
                versions.add(new Version(table.id,old,"DELETE",List.of(),change.eventId));
            if(next!=null){
                if(change.after.stream().anyMatch(cell->!cell.present))
                    throw new IllegalArgumentException("HBASE_TARGET_ROW_INVALID");
                versions.add(new Version(table.id,next,"PUT",change.after,change.eventId));
            }
        }
        return versions;
    }
}
