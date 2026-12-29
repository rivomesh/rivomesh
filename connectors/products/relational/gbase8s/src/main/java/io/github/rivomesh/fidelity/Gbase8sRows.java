package io.github.rivomesh.fidelity;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class Gbase8sRows extends NativeRows {
    public Gbase8sRows() {
        super("GBASE_8S", Set.of("GBASE_8S"),
            Set.of("TRANSACTIONAL_OUTBOX", "GBASE8S_CDC_V66"),
            Map.ofEntries(
                Map.entry("SERIAL", INTEGER),
                Map.entry("DATETIME", LOCAL),
                Map.entry("INTERVAL", TEXT),
                Map.entry("MONEY", DECIMAL)));
    }

    @Override protected String nativeName(ResultSetMetaData metadata, int index) throws SQLException {
        // Keep the full unit range and fractional precision in driverType for drift checks.
        String name=metadata.getColumnTypeName(index);
        return switch (name) {
            case "serial" -> "SERIAL";
            case "money" -> "MONEY";
            case "interval day(3) to fraction(5)" -> "INTERVAL";
            case "datetime year to fraction(5)" -> "DATETIME";
            default -> name;
        };
    }
}
