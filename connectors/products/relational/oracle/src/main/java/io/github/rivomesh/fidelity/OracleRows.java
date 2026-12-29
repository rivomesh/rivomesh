package io.github.rivomesh.fidelity;

import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class OracleRows extends NativeRows {
    public OracleRows() {
        super("ORACLE", Set.of("ORACLE"),
            Set.of("TRANSACTION_LOG"),
            Map.ofEntries(
                Map.entry("NUMBER", DECIMAL),
                Map.entry("DATE", LOCAL),
                Map.entry("RAW", BYTES),
                Map.entry("CLOB", CLOB)));
    }

    @Override protected void validate(Descriptor field) {
        if(field.nativeDefinition().equals("NUMBER"))
            require(!field.parameters().get("modifiers").contains("-"),"NEGATIVE_SCALE");
    }
}
