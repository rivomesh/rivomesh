package io.github.rivomesh.cdc;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.ZipFile;

/** Reads assets from the same artifact as an installed provider. */
public final class ConnectorResources {
    private ConnectorResources() {}

    public static byte[] read(Object provider, String resource, int limit) {
        if (!resource.startsWith("META-INF/rivomesh/") || resource.contains("..") || resource.contains("\\")) return null;
        var source = provider.getClass().getProtectionDomain().getCodeSource();
        if (source == null || !"file".equals(source.getLocation().getProtocol())) return null;
        try {
            var location = Path.of(source.getLocation().toURI());
            byte[] bytes;
            if (Files.isDirectory(location)) {
                try (var input = Files.newInputStream(location.resolve(resource))) {
                    bytes = input.readNBytes(limit + 1);
                }
            } else {
                try (var jar = new ZipFile(location.toFile())) {
                    var entry = jar.getEntry(resource);
                    if (entry == null) return null;
                    try (var input = jar.getInputStream(entry)) {
                        bytes = input.readNBytes(limit + 1);
                    }
                }
            }
            return bytes.length <= limit ? bytes : null;
        } catch (IOException | URISyntaxException invalid) {
            return null;
        }
    }
}
