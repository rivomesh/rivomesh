package io.github.rivomesh.fidelity;

import java.util.Map;

public final class ClickHouseBusinessRows extends AnalyticalRows {
    public ClickHouseBusinessRows(){
        super("CLICKHOUSE","APPEND_FEED","MergeTree",false,Map.of(
                "UInt64", Kind.UINT64,
                "DateTime64(6)", Kind.DATETIME6,
                "Nullable(String)", Kind.TEXT,
                "Array(Nullable(Int32))", Kind.ARRAY_INT,
                "Map(String, Int32)", Kind.STRING_INT_MAP,
                "Tuple(Int32, String)", Kind.INT_TEXT_TUPLE,
                "LowCardinality(String)", Kind.TEXT));
    }
    @Override protected void validate(Layout layout,Column column){
        require(!layout.sort().equals("NONE"),"SORT");
        require(column.nullable()==column.definition().startsWith("Nullable("),"NULLABILITY");
    }
}
