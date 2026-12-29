package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class H2Rows extends NativeRows {
    public H2Rows() {
        super("H2_DATABASE", Set.of("H2"),
            Set.of("TRANSACTIONAL_OUTBOX"),
            Map.ofEntries(
                Map.entry("INTEGER", INTEGER),
                Map.entry("UUID", UUID),
                Map.entry("ARRAY", INT_ARRAY),
                Map.entry("JSON", JSON_BYTES),
                Map.entry("TIMESTAMP_WITH_TIME_ZONE", OFFSET)));
    }

    @Override protected String nativeName(java.sql.ResultSetMetaData meta, int i) throws java.sql.SQLException {
        return switch(meta.getColumnTypeName(i)){
            case "INTEGER ARRAY" -> "ARRAY";
            case "TIMESTAMP WITH TIME ZONE" -> "TIMESTAMP_WITH_TIME_ZONE";
            default -> super.nativeName(meta,i);
        };
    }

    @Override protected void validate(Descriptor field) {
        if(field.nativeDefinition().equals("ARRAY"))
            require("INTEGER ARRAY".equals(field.parameters().get("driverType")),"ARRAY_ELEMENT");
    }
}
