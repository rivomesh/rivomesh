package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.Model;

import java.nio.file.Path;

/** Supplies the existing native group-replication fixture through a saved source role. */
public final class SavedMysqlGroupFixture {
    private SavedMysqlGroupFixture() {}

    public static Config.Source bind(Config.Source source, Path directory) throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var first = source.nodes.getFirst();
            var definition = Model.JSON.createObjectNode();
            definition.put("id", "mysql-group").put("name", "MySQL group fixture").put("product", "MYSQL")
                    .put("endpoint", "jdbc:mysql://" + first + "/?" + source.jdbcOptions)
                    .put("username", source.username).put("credential", source.password);
            var members = definition.putObject("roles").putObject("SOURCE").putObject("mysqlGroup").putArray("additionalMembers");
            for (var member : source.nodes.subList(1, source.nodes.size())) members.add(member.toString());
            String revision = (String) registry.save(null, definition).get("revision");
            ObjectNode transport = Model.JSON.valueToTree(source);
            transport.remove(java.util.List.of("host", "port", "nodes", "username", "password", "jdbcOptions", "sslMode"));
            var document = Model.JSON.createObjectNode().put("formatVersion", io.github.rivomesh.PipelineConfig.FORMAT_VERSION).set("source", transport);
            var pins = Model.JSON.createObjectNode();
            pins.putObject("source").put("id", "mysql-group").put("revision", revision).put("role", "SOURCE");
            var materialized = ConnectionTaskBindings.materialize(document, pins, registry);
            Config.Source resolved = Model.JSON.treeToValue(materialized.path("source"), Config.Source.class);
            if (!"GROUP_REPLICATION".equals(resolved.topology)
                    || !source.nodes.stream().map(Object::toString).toList()
                            .equals(resolved.nodes.stream().map(Object::toString).toList()))
                throw new AssertionError("Saved group should restore the same ordered member endpoints");
            return resolved;
        }
    }
}
