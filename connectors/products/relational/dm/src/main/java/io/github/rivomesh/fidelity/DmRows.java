package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class DmRows extends NativeRows {
    public DmRows() {
        super("DM", Set.of("DM"),
            Set.of("TRANSACTIONAL_OUTBOX", "DM_LOGMNR_V1"),
            Map.ofEntries(
                Map.entry("INT", INTEGER),
                Map.entry("INTEGER", INTEGER),
                Map.entry("NUMBER", DECIMAL),
                Map.entry("VARCHAR", TEXT),
                Map.entry("VARCHAR2", TEXT)));
    }
}
