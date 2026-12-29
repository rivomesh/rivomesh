package io.github.rivomesh;

import java.util.Set;

public final class GaussDbGridPlan extends PgGridPlan {
    @Override void nativeCasts(Column column,java.util.Map<String,String> casts) {
        if (column.jdbcType()==java.sql.Types.ARRAY) casts.put(column.name(),"text[]");
        if (column.jdbcType()==java.sql.Types.NVARCHAR) casts.put(column.name(),"nvarchar2");
        if (column.jdbcType()==java.sql.Types.LONGVARCHAR) casts.put(column.name(),"jsonb");
    }

    @Override public Descriptor descriptor() {
        return new Descriptor("GAUSSDB", "change.plan", 1, View.TABLE,
                Set.of(Action.INSERT,Action.UPDATE,Action.DELETE), 200);
    }
}
