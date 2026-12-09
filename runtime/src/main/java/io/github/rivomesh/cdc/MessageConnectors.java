package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.SyncFailure;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.zip.ZipFile;

/** One startup registry for all message providers in the process classpath. */
public final class MessageConnectors {
    public record Logo(byte[] bytes, String digest) {
        public Logo { bytes = bytes.clone(); }
        @Override public byte[] bytes() { return bytes.clone(); }
    }

    public record Entry(ConnectorProvider provider, ConnectorProvider.Profile profile, String origin,
                        Logo logo, String problem) {
        public String logoUrl() {
            return MessageConnectors.logoUrl(profile.product(), logo);
        }
    }

    private static final int MAX_LOGO_BYTES = 512 * 1024;
    private static final int MAX_LOGO_DIMENSION = 2048;
    private static final byte[] PNG = {(byte)137,80,78,71,13,10,26,10};
    private static final Map<String,Entry> ENTRIES = discover(ServiceLoader.load(ConnectorProvider.class));

    private MessageConnectors() {}

    public static Collection<Entry> entries() { return ENTRIES.values(); }
    public static Entry find(String product) { return product == null ? null : ENTRIES.get(product); }
    public static boolean productId(String id) { return id != null && id.matches("[A-Z][A-Z0-9_]{0,31}"); }
    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("MESSAGE_CONNECTOR_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    static String logoUrl(String product, Logo logo) {
        return logo == null ? null : "/connector-logo/" + product + "/" + logo.digest() + ".png";
    }

    static boolean validOptionKey(String key) {
        return key != null && key.matches("[a-z][a-zA-Z0-9]{0,47}")
                && !key.toLowerCase(Locale.ROOT).matches(".*(secret|credential|password|token).*");
    }

    public static boolean configurationCode(String code) {
        return code != null && code.matches("CONNECTOR_SPI_VERSION_UNSUPPORTED|TARGET_CONNECTOR_KIND_INVALID|"
                + "MESSAGE_NATIVE_RELAY_UNAVAILABLE|MESSAGE_PREPARED_DESTINATION_UNAVAILABLE|"
                + "MESSAGE_SOURCE_(?:PROVIDER_NOT_INSTALLED|PROFILE_UNSUPPORTED|CONFIG_INVALID|TARGET_PROFILE_UNAVAILABLE|OPTION_INVALID|OPTION_REQUIRED|OPTION_UNKNOWN)|"
                + "STATEFUL_TARGET_PROVIDER_NOT_INSTALLED|HISTORICAL_START_PROVIDER_NOT_INSTALLED|SNAPSHOT_FILE_[A-Z_]+|NATIVE_SNAPSHOT_[A-Z_]+|SOURCE_CONNECTOR_KIND_INVALID|"
                + "ANALYTICAL_TARGET_(?:PROVIDER_NOT_INSTALLED|PROFILE_UNSUPPORTED|OPTION_INVALID|OPTION_REQUIRED|OPTION_UNKNOWN|ENDPOINT_INVALID)|"
                + "JDBC_TARGET_(?:PROVIDER_NOT_INSTALLED|ENDPOINT_INVALID|OPTION_INVALID|OPTION_REQUIRED|OPTION_UNKNOWN|PROFILE_UNSUPPORTED|IDENTITY_UNAVAILABLE)|MESSAGE_CONNECTOR_(?:"
                + "NOT_INSTALLED|OPTION_INVALID|OPTION_REQUIRED|OPTION_UNKNOWN|OPTIONS_ON_LEGACY_TARGET|"
                + "LEGACY_OPTIONS_UNSUPPORTED|PROFILE_UNSUPPORTED|RESOURCE_INVALID)");
    }

    public static boolean externalProduct(String product) {
        var entry = find(product);
        return entry != null && !MessageConnectorV1.known(product) && !BrokerMessageBindings.target(product);
    }

    static Map<String,Entry> discover(Iterable<ConnectorProvider> providers) {
        var entries = new TreeMap<String,Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String id = profile.product();
            if (!productId(id) || id.equals("PROVIDED_MESSAGE"))
                throw new IllegalStateException("MESSAGE_CONNECTOR_DESCRIPTOR_INVALID");
            if (!MessageConnectorV1.known(id) && !BrokerMessageBindings.target(id) && (TargetProduct.legacyJdbcAlias(id) || Arrays.stream(TargetProduct.values()).anyMatch(product -> product.name().equals(id) || product.wireId().equals(id))))
                throw new IllegalStateException("MESSAGE_CONNECTOR_PRODUCT_RESERVED " + id);
            Set<String> options = new HashSet<>();
            for (var option : profile.options()) {
                if (!validOptionKey(option.key()) || !options.add(option.key()))
                    throw new IllegalStateException("MESSAGE_CONNECTOR_DESCRIPTOR_INVALID");
            }
            String origin = provider.getClass().getName();
            var codeSource = provider.getClass().getProtectionDomain().getCodeSource();
            if (codeSource != null) origin += "@" + codeSource.getLocation();
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var pairing = problem == null ? provider.taskPairing() : null;
            if (pairing != null && (!pairing.externalJournalProducts().isEmpty()
                    || !pairing.modes().equals(Set.of(TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL))))
                throw new IllegalStateException("MESSAGE_CONNECTOR_DESCRIPTOR_INVALID");
            var entry = new Entry(provider,profile,origin,loadLogo(provider,profile.logoResource()),problem);
            var previous = entries.putIfAbsent(id,entry);
            if (previous != null) throw new IllegalStateException(
                    "MESSAGE_CONNECTOR_DUPLICATE_PRODUCT " + id + " " + previous.origin() + " " + origin);
        }
        return Collections.unmodifiableMap(entries);
    }

    public static Map<String,String> options(Entry entry, Map<String,String> supplied) {
        return options(entry.profile().options(), supplied, "MESSAGE_CONNECTOR");
    }

    public static Map<String,String> options(List<ConnectorProvider.Option> options, Map<String,String> supplied, String prefix) {
        var result = new TreeMap<String,String>();
        for (var option : options) {
            String value = supplied.getOrDefault(option.key(),option.defaultValue());
            if (value == null) {
                if (option.required()) throw new IllegalArgumentException(prefix + "_OPTION_REQUIRED");
            } else if (value.isBlank() || value.length() > 2048 || value.chars().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException(prefix + "_OPTION_INVALID");
            } else result.put(option.key(),value);
        }
        if (!result.keySet().containsAll(supplied.keySet()))
            throw new IllegalArgumentException(prefix + "_OPTION_UNKNOWN");
        return Collections.unmodifiableMap(result);
    }

    public static Map<String,String> identityOptions(Entry entry, Map<String,String> options) {
        var result = new TreeMap<>(options);
        entry.profile().options().stream().filter(option -> !option.physicalIdentity())
                .forEach(option -> result.remove(option.key()));
        return result;
    }

    public static Map<String,Object> describe(Entry entry) {
        var catalog = new TreeMap<String, Object>(Map.of("name",entry.profile().name(),"profile",entry.profile().profile(),
                "logo",Objects.toString(entry.logoUrl(),""),"options",entry.profile().options(),
                "external",externalProduct(entry.profile().product()),"available",entry.problem() == null));
        if (entry.problem() == null) TargetPairings.describe(catalog, entry.provider().taskPairing());
        return Map.copyOf(catalog);
    }

    public static ConfirmedPublisher open(Entry entry, ConnectorProvider.Settings settings, String binding) throws Exception {
        try { return entry.provider().open(settings,binding); }
        catch (LinkageError missing) { throw dependency(missing); }
    }

    public static void probe(Entry entry, ConnectorProvider.Settings settings) throws Exception {
        try { entry.provider().probe(settings); }
        catch (LinkageError missing) { throw dependency(missing); }
    }

    private static SyncFailure dependency(LinkageError missing) {
        return new SyncFailure("MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE","MESSAGE_PUBLICATION",false,
                "The installed message connector needs a compatible SDK",missing,null,0,null);
    }

    static Logo loadLogo(Object provider, String resource) {
        if (resource == null || !resource.startsWith("META-INF/rivomesh/") || !resource.endsWith(".png")
                || resource.contains("..") || resource.contains("\\")) return null;
        var source = provider.getClass().getProtectionDomain().getCodeSource();
        if (source == null || !"file".equals(source.getLocation().getProtocol())) return null;
        try {
            var location = Path.of(source.getLocation().toURI());
            byte[] bytes;
            // Read only the resource owned by the provider's own artifact.
            if (Files.isDirectory(location)) {
                try (var input = Files.newInputStream(location.resolve(resource))) {
                    bytes = input.readNBytes(MAX_LOGO_BYTES + 1);
                }
            } else {
                try (var jar = new ZipFile(location.toFile())) {
                    var entry = jar.getEntry(resource);
                    if (entry == null) return null;
                    try (var input = jar.getInputStream(entry)) { bytes = input.readNBytes(MAX_LOGO_BYTES + 1); }
                }
            }
            if (bytes.length < 24 || bytes.length > MAX_LOGO_BYTES
                    || !Arrays.equals(bytes,0,PNG.length,PNG,0,PNG.length)) return null;
            var header = java.nio.ByteBuffer.wrap(bytes);
            if (header.getInt(12) != 0x49484452 || header.getInt(16) <= 0 || header.getInt(16) > MAX_LOGO_DIMENSION
                    || header.getInt(20) <= 0 || header.getInt(20) > MAX_LOGO_DIMENSION) return null;
            return new Logo(bytes,Codec.sha256(bytes));
        } catch (IOException | URISyntaxException invalid) {
            return null;
        }
    }
}
