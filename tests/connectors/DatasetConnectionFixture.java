package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import java.nio.file.Path;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

/** Exercise the same saved-connection boundary as the task wizard, with loopback test instances. */
public final class DatasetConnectionFixture {
    private DatasetConnectionFixture() {}

    public static PipelineConfig bind(Path directory, PipelineConfig config, PipelineConfig west) throws Exception {
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {})) {
            var pins = Model.JSON.createObjectNode();
            for (var src : List.of(config.source,west.source)) {
                String id = src.clusterId;
                var entry = Model.JSON.createObjectNode().put("id",id).put("name",id).put("product","MYSQL")
                        .put("endpoint","jdbc:mysql://127.0.0.1:"+src.port+"/?"+src.jdbcOptions)
                        .put("username",src.username).put("credential",src.password);
                entry.putObject("roles").putObject("SOURCE");
                pins.putObject(id.equals("east") ? "source" : "datasetSource_"+id)
                        .put("id",id).put("revision",(String)registry.save(null,entry).get("revision")).put("role","SOURCE");
            }
            var target = config.targets.getFirst();
            var out = Model.JSON.createObjectNode().put("id","sink").put("name","sink").put("product","POSTGRESQL")
                    .put("endpoint",target.url).put("username",target.username).put("credential",target.password);
            out.putObject("roles").putObject("SINK");
            pins.putObject("targets").putObject(target.id).put("id","sink")
                    .put("revision",(String)registry.save(null,out).get("revision")).put("role","SINK");
            ObjectNode doc = Model.JSON.valueToTree(config);
            ((ObjectNode)doc.path("journal")).remove(List.of("url","username","password"));
            ((ObjectNode)doc.path("source")).remove(List.of("host","port","nodes","username","password","jdbcOptions","sslMode"));
            ((ObjectNode)doc.path("targets").get(0)).remove(List.of("url","username","password"));
            var incomplete = pins.deepCopy();
            incomplete.remove("datasetSource_west");
            assertThrows(IllegalArgumentException.class,()->ConnectionTaskBindings.materializeReferences(doc,incomplete,registry));
            var inline = doc.deepCopy();
            inline.putArray("datasetReaders").addObject().put("host","localhost");
            assertThrows(IllegalArgumentException.class,()->ConnectionTaskBindings.materializeReferences(inline,pins,registry));
            var resolved = ConnectionTaskBindings.materializeReferences(doc,pins,registry);
            var template = ConnectionTaskBindings.referenceTemplate(resolved);
            assertFalse(template.has("datasetReaders"));
            assertFalse(template.toString().contains(config.source.password));
            ConnectionTaskBindings.requireSameEndpoints(resolved,ConnectionTaskBindings.materializeReferences(template,null,registry));
            var duplicate = resolved.deepCopy();
            ((ObjectNode)duplicate.path("datasetReaders").get(0)).put("port",config.source.port);
            assertThrows(IllegalArgumentException.class,()->PipelineConfig.parse(duplicate.toString(),directory).validate());
            return PipelineConfig.parse(resolved.toString(),directory);
        }
    }
}
