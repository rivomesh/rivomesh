package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class SqlServerRows extends NativeRows {
    public SqlServerRows() {
        super("SQLSERVER", Set.of("TSQL"),
            Set.of("DATABASE_CDC"),
            Map.ofEntries(
                Map.entry("int", INTEGER),
                Map.entry("datetime2", LOCAL),
                Map.entry("datetimeoffset", OFFSET),
                Map.entry("uniqueidentifier", TEXT),
                Map.entry("nvarchar", TEXT)));
    }
}
