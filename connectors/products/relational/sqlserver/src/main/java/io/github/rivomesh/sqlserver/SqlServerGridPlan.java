package io.github.rivomesh.sqlserver;

import java.util.*;
import io.github.rivomesh.JdbcGridPlan;

public final class SqlServerGridPlan extends JdbcGridPlan {
    @Override public Descriptor descriptor(){
        return new Descriptor("SQLSERVER","change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),16);
    }
    @Override protected String quote(String name) { return SqlServerGrid.quote(name); }
    @Override protected String predicate(String n,int type) {
        return !character(type)?quote(n)+" = ?":"CONVERT(varbinary(max),CONVERT(nvarchar(max),"+quote(n)
                +")) = CONVERT(varbinary(max),CONVERT(nvarchar(max),?))";
    }
}
