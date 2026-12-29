package io.github.rivomesh.fidelity;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class OscarRows extends NativeRows {
    public OscarRows() {
        super("OSCAR", Set.of("OSCAR"),
            Set.of("TRANSACTIONAL_OUTBOX"),
            Map.ofEntries(
                Map.entry("INTEGER", INTEGER),
                Map.entry("DECIMAL", DECIMAL),
                Map.entry("CHAR", TEXT),
                Map.entry("TIMESTAMP", LOCAL_TEXT)));
    }

    @Override
    protected String nativeName(ResultSetMetaData metadata, int index) throws SQLException {
        // Oscar JDBC 7.20 exposes the server type names, including int4 for INTEGER.
        String name = metadata.getColumnTypeName(index);
        return switch (name) {
            case "int4" -> "INTEGER";
            case "numeric" -> "DECIMAL";
            case "char" -> "CHAR";
            case "timestamp" -> "TIMESTAMP";
            default -> name;
        };
    }
}
