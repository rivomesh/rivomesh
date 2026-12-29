package io.github.rivomesh.fidelity;

import java.util.Map;

public final class CloudberryBusinessRows extends AnalyticalRows {
    public CloudberryBusinessRows(){
        super("CLOUDBERRY","TRANSACTIONAL_OUTBOX","HEAP",true,Map.of(
                "integer", Kind.INT,
                "numeric(12,2)", Kind.DECIMAL,
                "character varying(8)", Kind.TEXT8));
    }
}
