package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class Gbase8cRows extends NativeRows {
    public Gbase8cRows() {
        super("GBASE_8C", Set.of("PG"),
            Set.of("TRANSACTIONAL_OUTBOX", "GBASE8C_MPPDB_V1"),
            Map.ofEntries(
                Map.entry("int4", INTEGER),
                Map.entry("varchar", TEXT),
                Map.entry("bytea", BYTES)));
    }
}
