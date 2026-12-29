package io.github.rivomesh.fidelity;

import java.util.Map;

public final class GreenplumBusinessRows extends AnalyticalRows {
    public GreenplumBusinessRows(){
        super("GREENPLUM","TRANSACTIONAL_OUTBOX","HEAP",true,Map.of(
                "integer", Kind.INT,
                "numeric(12,2)", Kind.DECIMAL,
                "integer[]", Kind.ARRAY_INT));
    }
}
