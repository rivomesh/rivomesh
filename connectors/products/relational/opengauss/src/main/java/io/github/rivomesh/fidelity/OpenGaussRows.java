package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class OpenGaussRows extends NativeRows {
    public OpenGaussRows() {
        super("OPENGAUSS", Set.of("PG", "A"),
            Set.of("LOGICAL_REPLICATION"),
            Map.ofEntries(
                Map.entry("int4", INTEGER),
                Map.entry("numeric", DECIMAL),
                Map.entry("timestamp", LOCAL),
                Map.entry("varchar", TEXT)));
    }
}
