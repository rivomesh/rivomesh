import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

/** Assemble the V1 compatibility resources independently of installed product JARs. */
public final class AssembleConnectorCatalog {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private AssembleConnectorCatalog() {}

    private record Candidate(String track, int order, ObjectNode entry) {}

    public static void main(String[] args) throws IOException {
        Path commonResources = Path.of(args[0]);
        Path products = Path.of(args[1]);
        Path output = Path.of(args[2]);
        Path docs = Path.of(args[3]);
        var modules = new ArrayList<Path>();
        for (Path category : children(products)) modules.addAll(children(category));
        modules.sort(Comparator.comparing(module -> module.getFileName().toString()));
        writeCandidates(modules, output.resolve("console"));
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
        Files.writeString(output.resolve("console/adapter-roadmap.js"),
                "window.RivomeshLegacyJdbcProfiles = " + JSON.writeValueAsString(jdbcProfiles) + ";\n",
                StandardOpenOption.APPEND);
        Files.deleteIfExists(jdbcWizard);
    }

    private static void writeCandidates(List<Path> modules, Path console) throws IOException {
        var candidates = new ArrayList<Candidate>();
        var ids = new HashSet<String>();
        for (Path module : modules) {
            Path descriptor = module.resolve("catalog-v1.json");
            if (!Files.isRegularFile(descriptor)) continue;
            var document = JSON.readTree(descriptor.toFile());
            String track = document.path("track").asText();
            JsonNode entry = document.get("entry");
            JsonNode order = document.get("order");
            if (!List.of("roadmap", "assessment", "product").contains(track)
                    || !(entry instanceof ObjectNode object)
                    || !object.path("id").asText().matches("[A-Z][A-Z0-9_]{0,63}")
                    || !object.path("category").asText().matches("[A-Z][A-Z0-9_]{0,31}")
                    || object.path("name").asText().isBlank()
                    || (order != null && (!order.isIntegralNumber() || !order.canConvertToInt() || order.intValue() < 1))) {
                throw new IOException("Invalid product catalog declaration: " + descriptor);
            }
            String id = object.path("id").asText();
            if (!ids.add(id)) throw new IOException("Duplicate product catalog ID " + id + " in " + descriptor);
            validateCandidate(track, object, descriptor);
            candidates.add(new Candidate(track, order == null ? Integer.MAX_VALUE : order.intValue(), object));
        }
        candidates.sort(Comparator.comparingInt(Candidate::order).thenComparing(candidate -> candidate.entry().path("id").asText()));
        Files.createDirectories(console);
        Files.writeString(console.resolve("adapter-roadmap.js"),
                catalogScript(candidates, "roadmap", "RivomeshAdapterRoadmap")
                        + catalogScript(candidates, "product", "RivomeshAdapterProductDetails"));
        Files.writeString(console.resolve("adapter-assessments.js"),
                catalogScript(candidates, "assessment", "RivomeshAdapterAssessments"));
    }

    private static void validateCandidate(String track, ObjectNode entry, Path descriptor) throws IOException {
        if (entry.has("icon") && !entry.path("icon").asText().matches("(?:assessments/)?[a-zA-Z0-9_-]+\\.(?:png|svg|ico)")) {
            throw new IOException("Invalid product catalog artwork path: " + descriptor);
        }
        if (track.equals("assessment") || track.equals("product")) {
            for (String field : List.of("description", "descriptionZh")) {
                if (!entry.path(field).isTextual() || entry.path(field).asText().isBlank())
                    throw new IOException("Missing " + field + " in " + descriptor);
            }
        } else {
            for (String field : List.of("zh", "en")) {
                JsonNode notes = entry.path(field);
                if (!notes.isArray() || notes.size() != 2 || !notes.get(0).isTextual() || !notes.get(1).isTextual()) {
                    throw new IOException("Expected source and target notes for " + field + " in " + descriptor);
                }
            }
        }
        if (track.equals("product")) validateWebsite("website", entry, descriptor);
        if (track.equals("product") || entry.has("commercialSupport") || entry.has("commercialSupportZh") || entry.has("supportWebsite")) {
            for (String field : List.of("commercialSupport", "commercialSupportZh")) {
                if (!entry.path(field).isTextual() || entry.path(field).asText().isBlank())
                    throw new IOException("Missing " + field + " in " + descriptor);
            }
            validateWebsite("supportWebsite", entry, descriptor);
        }
    }

    private static void validateWebsite(String field, ObjectNode entry, Path descriptor) throws IOException {
        URI address;
        try { address = URI.create(entry.path(field).asText()); }
        catch (IllegalArgumentException invalid) { throw new IOException("Invalid " + field + " in " + descriptor, invalid); }
        if (!"https".equals(address.getScheme()) || address.getHost() == null || address.getUserInfo() != null)
            throw new IOException("Invalid " + field + " in " + descriptor);
    }

    private static String catalogScript(List<Candidate> candidates, String track, String property) throws IOException {
        var entries = JSON.createArrayNode();
        for (Candidate candidate : candidates) {
            if (candidate.track().equals(track)) entries.add(candidate.entry());
        }
        return "window." + property + " = " + JSON.writeValueAsString(entries) + ";\n";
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
