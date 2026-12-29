package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class KingbaseRows extends NativeRows {
    public KingbaseRows() {
        super("KINGBASE", Set.of("PG"),
            Set.of("TRANSACTIONAL_OUTBOX", "KINGBASE_DECODERBUFS_V1"),
            Map.ofEntries(
                Map.entry("int4", INTEGER),
                Map.entry("varchar", TEXT),
                Map.entry("numeric", DECIMAL)));
    }
}
