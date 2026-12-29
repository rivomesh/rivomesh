package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class Db2Rows extends NativeRows {
    public Db2Rows() {
        super("IBM_DB2", Set.of("DB2"),
            Set.of("TRANSACTIONAL_OUTBOX", "DB2_READ_LOG_V1"),
            Map.ofEntries(
                Map.entry("INTEGER", INTEGER),
                Map.entry("VARCHAR", TEXT),
                Map.entry("DECFLOAT", DECIMAL),
                Map.entry("TIMESTAMP", LOCAL)));
    }

    @Override protected void topology(Scope scope, String route, Mode mode) {
        super.topology(scope, route, mode);
        require(!route.equals("DB2_READ_LOG_V1") || mode == Mode.INCREMENTAL, "NO_LOG_HANDOFF");
    }
}
