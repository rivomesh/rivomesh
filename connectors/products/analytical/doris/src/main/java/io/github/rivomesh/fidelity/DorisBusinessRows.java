package io.github.rivomesh.fidelity;

import java.util.Map;

public final class DorisBusinessRows extends AnalyticalRows {
    public DorisBusinessRows(){
        super("DORIS","APPEND_FEED","DUPLICATE KEY",false,Map.of(
                "LARGEINT", Kind.LARGEINT,
                "DECIMAL(12,2)", Kind.DECIMAL,
                "ARRAY<INT>", Kind.ARRAY_INT,
                "MAP<STRING,INT>", Kind.STRING_INT_MAP,
                "STRUCT<n:INT,s:STRING>", Kind.INT_TEXT_STRUCT));
    }
    @Override protected void validate(Layout layout,Column column){
        require(!layout.distribution().isEmpty(),"DISTRIBUTION");
    }
}
