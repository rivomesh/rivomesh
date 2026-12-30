package io.github.rivomesh.fidelity;

import java.util.Map;

public final class Gbase8aBusinessRows extends AnalyticalRows {
    public Gbase8aBusinessRows(){
        super("GBASE_8A","APPEND_FEED","EXPRESS",false,Map.of(
                "INT", Kind.INT,
                "DECIMAL(12,2)", Kind.DECIMAL,
                "CHAR(8)", Kind.CHAR8,
                "VARBINARY(8)", Kind.BINARY,
                "DATETIME", Kind.DATETIME6,
                "TIMESTAMP(6)", Kind.DATETIME6));
    }
}
