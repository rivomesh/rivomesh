package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.OracleDdlEvidence;
import io.github.rivomesh.cdc.TableSchema;
import java.util.List;

/** Source-side proof of a narrowly scoped, drained archived Oracle column addition. */
public record OracleColumnTransition(TableSchema before,TableSchema after,SourcePosition position,
                                     String column,int precision,int scale,String oracleType) {
    public static OracleColumnTransition inspect(PipelineConfig config,String generation,SourcePosition checkpoint,
                                                 List<SourcePosition> dependencies,List<TableSchema> history,
                                                 OracleDdlEvidence event)throws Exception{
        try(var source=new OracleCdcSource(config,generation)){
            source.validateFailover(checkpoint,dependencies);
            return source.reviewColumnTransition(checkpoint,history,event);
        }
    }

    static OracleColumnTransition compare(List<TableSchema> history,List<TableSchema> live,SourcePosition position,
                                          OracleArchiveRead.ColumnAddition addition){
        var previous=history.stream().filter(t->addition.owner().equals(t.database)&&addition.table().equals(t.name)).findFirst()
                .orElseThrow(OracleColumnTransition::changed);
        String id=previous.id;
        var current=live.stream().filter(t->id.equals(t.id)).findFirst().orElseThrow(OracleColumnTransition::changed);
        if(previous.primaryKey.isEmpty()||history.size()!=live.size()||current.columns.size()!=previous.columns.size()+1)
            throw changed();
        var candidate=Codec.decode(Codec.encode(current),TableSchema.class);
        var added=candidate.columns.removeLast();
        candidate.version=previous.version;
        if(!addition.matches(added)
                ||!Codec.encode(previous).equals(Codec.encode(candidate)))throw changed();
        for(var old:history){
            if(id.equals(old.id))continue;
            var unchanged=live.stream().filter(t->old.id.equals(t.id)).findFirst().orElseThrow(OracleColumnTransition::changed);
            unchanged.version=old.version;
            if(!Codec.encode(old).equals(Codec.encode(unchanged)))throw changed();
        }
        candidate.columns.add(added);
        candidate.version=Math.addExact(previous.version,1);
        candidate.validate();
        return new OracleColumnTransition(previous,candidate,position,addition.column(),addition.precision(),addition.scale(),
                addition.declaration());
    }

    private static IllegalStateException changed(){
        return new IllegalStateException("ORACLE_DDL_COLUMN_LAYOUT_CHANGED");
    }
}
