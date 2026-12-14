import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Assemble the V1 compatibility resources independently of installed product JARs. */
public final class AssembleConnectorCatalog {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private AssembleConnectorCatalog() {}

    public static void main(String[] args) throws IOException {
        Path commonResources = Path.of(args[0]);
        Path products = Path.of(args[1]);
        Path output = Path.of(args[2]);
        Path docs = Path.of(args[3]);
        var modules = new ArrayList<Path>();
        for (Path category : children(products)) modules.addAll(children(category));
        modules.sort(Comparator.comparing(module -> module.getFileName().toString()));
        copy(commonResources, output);
        for (Path product : modules) {
            Path compatibility = product.resolve("compatibility");
            if (Files.isDirectory(compatibility)) {
                copy(compatibility, output);
                copyProductManuals(product, compatibility, docs, output);
            }
        }
        Path jdbcWizard = output.resolve("console/jdbc-wizard-v1.json");
        JsonNode jdbcProfiles = Files.isRegularFile(jdbcWizard) ? JSON.readTree(jdbcWizard.toFile()) : JSON.createObjectNode();
        Files.createDirectories(output.resolve("console"));
        Files.writeString(output.resolve("console/jdbc-profiles.js"),
                "window.RivomeshLegacyJdbcProfiles = " + JSON.writeValueAsString(jdbcProfiles) + ";\n",
                StandardOpenOption.APPEND);
        Files.deleteIfExists(jdbcWizard);
    }

    private static void copyProductManuals(Path product, Path compatibility, Path docs, Path output) throws IOException {
        for (String descriptor : List.of("analytical-connections-v1.json", "jdbc-receipt-migration-v1.json")) {
            Path profiles = compatibility.resolve("META-INF/rivomesh").resolve(descriptor);
            if (!Files.isRegularFile(profiles)) continue;
            for (var profile : JSON.readTree(profiles.toFile())) {
                if (!profile.has("operatorManual")) continue;
                String manual = profile.path("operatorManual").asText();
                if (!manual.matches("[a-z0-9-]{1,64}"))
                    throw new IOException("Invalid product operator manual: " + profiles);
                for (String locale : List.of("en", "zh-CN")) {
                    Path target = output.resolve("console/operations").resolve(locale).resolve(manual + ".md");
                    Path ownManual = product.resolve("docs").resolve(locale).resolve(manual + ".md");
                    Files.createDirectories(target.getParent());
                    Files.copy(Files.isRegularFile(ownManual) ? ownManual : docs.resolve(locale).resolve(manual + ".md"), target);
                }
            }
        }
    }

    private static List<Path> children(Path directory) throws IOException {
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isDirectory).sorted().toList();
        }
    }

    private static void copy(Path source, Path output) throws IOException {
        try (var paths = Files.walk(source)) {
            for (Path file : paths.filter(Files::isRegularFile).sorted().toList()) {
                Path relative = source.relativize(file);
                if (relative.startsWith(Path.of("console/brand/assessments"))) continue;
                Path target = output.resolve(relative);
                Files.createDirectories(target.getParent());
                if (!Files.exists(target)) {
                    Files.copy(file, target);
                    continue;
                }
                String name = relative.getFileName().toString();
                if (name.endsWith(".json")) {
                    JsonNode existing = JSON.readTree(target.toFile());
                    merge(existing, JSON.readTree(file.toFile()), relative.toString());
                    JSON.writerWithDefaultPrettyPrinter().writeValue(target.toFile(), existing);
                } else if (name.endsWith(".js") || name.endsWith(".css") || name.endsWith(".txt")
                        || relative.startsWith(Path.of("META-INF", "services"))) {
                    Files.writeString(target, "\n" + Files.readString(file), StandardOpenOption.APPEND);
                } else if (Files.mismatch(file, target) != -1) {
                    throw new IOException("Conflicting connector catalog resource: " + relative);
                }
            }
        }
    }

    private static void merge(JsonNode existing, JsonNode addition, String path) throws IOException {
        if (existing instanceof ArrayNode array && addition instanceof ArrayNode entries) {
            array.addAll(entries);
        } else if (existing instanceof ObjectNode object && addition instanceof ObjectNode fields) {
            for (var entry : fields.properties()) {
                String key = entry.getKey();
                if (object.has(key)) merge(object.get(key), entry.getValue(), path + "/" + key);
                else object.set(key, entry.getValue());
            }
        } else {
            throw new IOException("Conflicting connector catalog values: " + path);
        }
    }
}
