import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import org.w3c.dom.Element;
import org.w3c.dom.Node;

/** Generates the Maven module graph and default distribution dependencies. */
public final class ProductReactor {
    private static final String MAVEN = "http://maven.apache.org/POM/4.0.0";
    private static final Set<String> OPTIONS = Set.of("modules", "bundled", "standard", "omitWith", "support", "supportOmitWith");

    private record Artifact(String group, String id, String version) {}

    private record Module(String product, Path directory, Artifact artifact, boolean bundled, boolean standard,
                          String omitWith, boolean support, String supportOmitWith) {}

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]).toRealPath();
        Path output = Path.of(args[1]).toAbsolutePath().normalize();
        Path bundleDirectory = output.resolve("bundle");
        Files.createDirectories(bundleDirectory);
        output = output.toRealPath();
        bundleDirectory = bundleDirectory.toRealPath();

        Path standardDirectory = output.resolve("standard");
        Files.createDirectories(standardDirectory);

        Path supportDirectory = output.resolve("platform-support");
        Files.createDirectories(supportDirectory);

        var reactor = read(root.resolve("pom.xml"));
        var bundle = read(root.resolve("connectors/products/pom.xml"));
        var standard = read(root.resolve("connectors/products/pom.xml"));
        var support = read(root.resolve("connectors/products/pom.xml"));
        child(standard, "artifactId").setTextContent("rivomesh-standard-products");
        child(support, "artifactId").setTextContent("rivomesh-platform-support");
        child(child(support, "parent"), "relativePath").setTextContent(relative(supportDirectory, root.resolve("pom.xml")));
        child(child(bundle, "parent"), "relativePath").setTextContent(relative(bundleDirectory, root.resolve("pom.xml")));
        child(child(standard, "parent"), "relativePath").setTextContent(relative(standardDirectory, root.resolve("pom.xml")));

        Element coreModules = child(reactor, "modules");
        for (Element module : children(coreModules, "module")) {
            module.setTextContent(relative(output, root.resolve(module.getTextContent().strip())));
        }
        add(coreModules, "module", relative(output, bundleDirectory));
        add(coreModules, "module", relative(output, standardDirectory));
        add(coreModules, "module", relative(output, supportDirectory));
        var profiles = new TreeMap<String, List<Module>>();
        var modulesByProduct = discover(root.resolve("connectors/products"));
        var selectedProducts = selection(args.length > 2 ? args[2] : "all", modulesByProduct);
        var supportProfiles = new TreeMap<String, Element>();
        for (Module module : modulesByProduct) {
            if (module.support()) {
                var selectedSupport = supportProfiles.computeIfAbsent(module.supportOmitWith(), key -> profile(support, key));
                addDependency(selectedSupport, module.artifact());
            }
            profiles.computeIfAbsent(module.omitWith(), ignored -> new ArrayList<>()).add(module);
        }
        for (var profile : profiles.entrySet()) {
            Element selectedReactor = profile(reactor, profile.getKey());
            Element selectedBundle = profile(bundle, profile.getKey());
            Element selectedStandard = profile(standard, profile.getKey());
            Element modules = childOrAppend(selectedReactor, "modules");
            for (Module module : profile.getValue()) {
                add(modules, "module", relative(output, module.directory()));
                if (!selectedProducts.contains(module.product())) continue;
                if (module.standard()) addDependency(selectedStandard, module.artifact());
                else if (module.bundled()) addDependency(selectedBundle, module.artifact());
            }
        }
        write(bundle, bundleDirectory.resolve("pom.xml"));
        write(standard, standardDirectory.resolve("pom.xml"));
        write(support, supportDirectory.resolve("pom.xml"));
        write(reactor, output.resolve("pom.xml"));
    }

    private static List<Module> discover(Path products) throws Exception {
        var found = new ArrayList<Module>();
        var coordinates = new LinkedHashMap<Artifact, Path>();
        for (Path category : directories(products)) {
            for (Path product : directories(category)) {
                Path descriptor = product.resolve("connector-build.properties");
                boolean declared = Files.isRegularFile(descriptor);
                if (!declared && !Files.isRegularFile(product.resolve("pom.xml"))) continue;
                var properties = readOptions(descriptor, declared);
                List<String> modules = paths(properties.getProperty("modules", "."), descriptor);
                List<String> bundled = paths(properties.getProperty("bundled", "."), descriptor);
                List<String> standard = paths(properties.getProperty("standard", ""), descriptor);
                List<String> support = paths(properties.getProperty("support", ""), descriptor);
                if (!modules.containsAll(support)) throw new IOException("Undeclared support module in " + descriptor);
                if (modules.isEmpty() || !modules.containsAll(bundled) || !bundled.containsAll(standard)) {
                    throw new IOException("Standard modules must be bundled and bundled modules declared by " + descriptor);
                }
                String omitWith = profileProperty(properties, "omitWith", descriptor);
                String supportOmitWith = profileProperty(properties, "supportOmitWith", descriptor);
                if (!supportOmitWith.isEmpty() && support.isEmpty())
                    throw new IOException("Support module required in " + descriptor);
                for (String path : modules) {
                    Path directory = product.resolve(path).normalize().toRealPath();
                    if (!directory.startsWith(product)) throw new IOException("Module outside " + product);
                    Path pom = directory.resolve("pom.xml");
                    Element model = read(pom);
                    Artifact artifact = coordinates(model, pom);
                    Path previous = coordinates.putIfAbsent(artifact, directory);
                    if (previous != null) throw new IOException("Duplicate Maven artifact " + artifact + ": " + previous + " and " + directory);
                    String id = category.getFileName() + "/" + product.getFileName();
                    found.add(new Module(id, directory, artifact, bundled.contains(path), standard.contains(path),
                            omitWith, support.contains(path), supportOmitWith));
                }
            }
        }
        return found;
    }

    private static String profileProperty(Properties properties, String key, Path descriptor) throws IOException {
        String value = properties.getProperty(key, "").strip();
        if (!value.isEmpty() && !value.matches("[a-zA-Z][a-zA-Z0-9_.-]*"))
            throw new IOException("Invalid profile property in " + descriptor);
        return value;
    }

    private static Set<String> selection(String requested, List<Module> modules) throws IOException {
        var available = new LinkedHashSet<String>();
        for (Module module : modules) {
            if (module.bundled()) available.add(module.product());
        }
        if ("all".equals(requested)) return available;
        if ("none".equals(requested)) return Set.of();

        var selected = new LinkedHashSet<String>();
        for (String item : requested.split(",", -1)) {
            String product = item.strip();
            if (!available.contains(product)) throw new IOException("Unknown buildable product " + product);
            if (!selected.add(product)) throw new IOException("Repeated buildable product " + product);
        }
        return selected;
    }

    private static Properties readOptions(Path descriptor, boolean declared) throws IOException {
        var properties = new Properties();
        if (declared) {
            try (var reader = Files.newBufferedReader(descriptor)) {
                properties.load(reader);
            }
            if (!OPTIONS.containsAll(properties.stringPropertyNames())) {
                throw new IOException("Unknown build option in " + descriptor);
            }
        }
        return properties;
    }

    private static List<String> paths(String value, Path descriptor) throws IOException {
        if (value.isBlank()) return List.of();
        var paths = new ArrayList<String>();
        for (String item : value.split(",", -1)) {
            String path = item.strip();
            if (!path.matches("\\.|[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*") || paths.contains(path)) {
                throw new IOException("Invalid or repeated module path in " + descriptor + ": " + path);
            }
            paths.add(path);
        }
        return paths;
    }

    private static Artifact coordinates(Element model, Path pom) throws IOException {
        String group = inherited(model, "groupId");
        String id = content(model, "artifactId");
        String version = inherited(model, "version");
        if (!group.matches("[a-zA-Z0-9_.-]+") || !id.matches("[a-zA-Z0-9_.-]+") || !version.matches("[a-zA-Z0-9_.+-]+")) {
            throw new IOException("Expected explicit Maven coordinates or coordinates inherited from the parent in " + pom);
        }
        return new Artifact(group, id, version);
    }

    private static String inherited(Element model, String name) {
        String value = content(model, name);
        return value.isEmpty() ? content(child(model, "parent"), name) : value;
    }

    private static String content(Element root, String name) {
        Element element = child(root, name);
        return element == null ? "" : element.getTextContent().strip();
    }

    private static List<Path> directories(Path root) throws IOException {
        try (var paths = Files.list(root)) {
            return paths.filter(Files::isDirectory).filter(path -> !Files.isSymbolicLink(path)).sorted().toList();
        }
    }

    private static Element profile(Element project, String omitWith) {
        if (omitWith.isEmpty()) return project;
        Element profile = add(childOrAppend(project, "profiles"), "profile", null);
        add(profile, "id", "products-unless-" + omitWith);
        Element property = add(add(profile, "activation", null), "property", null);
        add(property, "name", "!" + omitWith);
        return profile;
    }

    private static void addDependency(Element project, Artifact artifact) {
        Element dependency = add(childOrAppend(project, "dependencies"), "dependency", null);
        add(dependency, "groupId", artifact.group());
        add(dependency, "artifactId", artifact.id());
        add(dependency, "version", artifact.version());
    }

    private static Element childOrAppend(Element parent, String name) {
        Element existing = child(parent, name);
        return existing == null ? add(parent, name, null) : existing;
    }

    private static Element child(Element parent, String name) {
        return parent == null ? null : children(parent, name).stream().findFirst().orElse(null);
    }

    private static List<Element> children(Element parent, String name) {
        var selected = new ArrayList<Element>();
        for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && MAVEN.equals(element.getNamespaceURI()) && name.equals(element.getLocalName())) {
                selected.add(element);
            }
        }
        return selected;
    }

    private static Element add(Element parent, String name, String value) {
        Element element = parent.getOwnerDocument().createElementNS(MAVEN, name);
        if (value != null) element.setTextContent(value);
        parent.appendChild(element);
        return element;
    }

    private static String relative(Path from, Path path) {
        return from.relativize(path).toString();
    }

    private static Element read(Path path) throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        return factory.newDocumentBuilder().parse(path.toFile()).getDocumentElement();
    }

    private static void write(Element model, Path target) throws Exception {
        var transformer = TransformerFactory.newInstance().newTransformer();
        transformer.setOutputProperty(OutputKeys.INDENT, "yes");
        transformer.transform(new DOMSource(model), new StreamResult(target.toFile()));
    }
}
