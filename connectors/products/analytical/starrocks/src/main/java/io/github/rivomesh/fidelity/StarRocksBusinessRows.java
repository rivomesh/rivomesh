package io.github.rivomesh.fidelity;

import java.util.Map;

public final class StarRocksBusinessRows extends AnalyticalRows {
    public StarRocksBusinessRows(){
        super("STARROCKS","APPEND_FEED","DUPLICATE KEY",false,Map.of(
                "LARGEINT", Kind.LARGEINT,
                "DECIMAL(12,2)", Kind.DECIMAL,
                "ARRAY<INT>", Kind.ARRAY_INT,
                "JSON", Kind.JSON));
    }
    @Override protected void validate(Layout layout,Column column){
        require(!layout.distribution().isEmpty(),"DISTRIBUTION");
    }
}
