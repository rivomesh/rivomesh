package io.github.rivomesh.fidelity;

import java.util.Map;

public final class HiveBusinessRows extends AnalyticalRows {
    public HiveBusinessRows(){
        super("HIVE","APPEND_FEED","ORC",false,Map.of(
                "INT", Kind.INT,
                "DECIMAL(12,2)", Kind.DECIMAL,
                "ARRAY<INT>", Kind.ARRAY_INT,
                "STRING", Kind.TEXT,
                "MAP<STRING,INT>", Kind.STRING_INT_MAP,
                "STRUCT<n:INT,s:STRING>", Kind.INT_TEXT_STRUCT));
    }
    @Override protected void validate(Layout layout,Column column){
        require(!layout.partition().equals("NONE"),"PARTITION");
    }
}
