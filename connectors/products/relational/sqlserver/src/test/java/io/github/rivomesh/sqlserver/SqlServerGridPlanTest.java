package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.WorkspaceExtension.*;
import java.sql.Types;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SqlServerGridPlanTest {
    private final SqlServerGridPlan planner=new SqlServerGridPlan();
    private final Origin origin=new Origin("sample","dbo","orders",List.of(
            new Column(0,"id",Types.BIGINT,true,false),
            new Column(1,"note",Types.VARCHAR,false,true)),null);
    private final Value id=new Value(0,"9"), note=new Value(1,"中文");

    @Test void preservesBinaryComparisonAndJdbcOrder(){
        var original=new Value(1,"old ");
        var result=planner.compile(origin,new Change(Action.UPDATE,List.of(id,original),List.of(note)));
        assertEquals("UPDATE [dbo].[orders] SET [note] = ? WHERE [id] = ? AND "
                +"CONVERT(varbinary(max),CONVERT(nvarchar(max),[note])) = CONVERT(varbinary(max),CONVERT(nvarchar(max),?))",result.template());
        assertEquals(List.of(note,id,original),result.parameters());
    }

    @Test void bindsNullAndRejectsPartialOrRekeyedRows(){
        var before=List.of(id,new Value(1,null));
        var delete=planner.compile(origin,new Change(Action.DELETE,before,List.of()));
        assertEquals("DELETE FROM [dbo].[orders] WHERE [id] = ? AND [note] IS NULL",delete.template());
        assertEquals(List.of(id),delete.parameters());
        assertThrows(IllegalArgumentException.class,()->planner.compile(origin,new Change(Action.UPDATE,before,List.of(id))));
        assertThrows(IllegalArgumentException.class,()->planner.compile(origin,new Change(Action.DELETE,List.of(id),List.of())));
    }
}
