package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class GaussRows extends NativeRows {
    public GaussRows() {
        super("GAUSSDB", Set.of("PG", "A", "B"),
            Set.of("LOGICAL_REPLICATION"),
            Map.ofEntries(
                Map.entry("int4", INTEGER),
                Map.entry("int8", INTEGER),
                Map.entry("numeric", DECIMAL),
                Map.entry("nvarchar2", TEXT),
                Map.entry("clob", TEXT),
                Map.entry("bytea", BYTES),
                Map.entry("jsonb", PG_TEXT),
                Map.entry("_text", PG_TEXT),
                Map.entry("timestamptz", PG_TEXT)));
    }

    @Override protected void topology(Scope scope, String route, Mode mode) {
        switch(scope.topology()) {
            case "SINGLE", "CN" -> { }
            case "DN" -> require(mode == Mode.INCREMENTAL, "NO_DN_HANDOFF");
            default -> throw invalid("TOPOLOGY");
        }
    }

    @Override protected boolean lossless(Scope from, Scope to, String source, String target) {
        if (!to.product().equals("POSTGRESQL") || !from.dialect().equals("PG") || !to.dialect().equals("PG")) return false;
        return switch(source) {
            case "nvarchar2" -> target.equals("varchar");
            case "clob" -> target.equals("text");
            default -> source.equals(target);
        };
    }
}
