package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.Files;
import java.nio.file.Path;

/** Materializes a persisted TLS source pin using the production binder. */
public final class SavedMysqlTls {
    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]);
        Path directory = Path.of(arguments[1]);
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            String id = "tls-fixture";
            String revision;
            try {
                revision = (String) registry.get(id).get("revision");
            } catch (java.util.NoSuchElementException absent) {
                var definition = Model.JSON.createObjectNode();
                definition.put("id", id).put("name", "TLS fixture").put("product", "MYSQL").put("endpoint", arguments[2])
                        .put("username", "root").put("credential", "${RM_RESTORE_MYSQL}");
                definition.putObject("roles").putObject("SOURCE");
                revision = (String) registry.save(null, definition).get("revision");
            }
            var pins = Model.JSON.createObjectNode();
            pins.putObject("source").put("id", id).put("revision", revision).put("role", "SOURCE");
            var config = Model.JSON.readTree(Files.readString(output));
            var bound = ConnectionTaskBindings.materialize(config, pins, registry);
            if (!"REQUIRED".equals(bound.path("source").path("sslMode").textValue()))
                throw new AssertionError("Saved JDBC transport mode was not applied to binlog capture");
            Files.writeString(output, Model.JSON.writeValueAsString(bound));
        }
    }
}
