package io.github.rivomesh.platform;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

/** Only packaged console resources are shared. HTML is rewritten per browser entry path. */
final class ConsoleAssets {
    private static final Pattern LINK = Pattern.compile("(?:src|href)=\"/([a-z0-9-]+\\.(?:css|js))\"");
    private static final ConcurrentHashMap<String, Asset> FILES = new ConcurrentHashMap<>();
    record Asset(byte[] plain, byte[] compressed, String query) {}

    static Asset get(String name) throws IOException {
        try {
            return FILES.computeIfAbsent(name, ConsoleAssets::load);
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private static Asset load(String name) {
        try (var in = ConsoleAssets.class.getResourceAsStream("/console/" + name)) {
            if (in == null) return null;
            var bytes = in.readNBytes(2 * 1024 * 1024 + 1);
            if (bytes.length > 2 * 1024 * 1024) throw new IOException("Console asset too large");
            if (name.equals("index.html")) return new Asset(bytes, null, null);
            if (!name.endsWith(".js") && !name.endsWith(".css")) return new Asset(bytes, null, null);
            var hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            return new Asset(bytes, gzip(bytes), "v=" + HexFormat.of().formatHex(hash));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // A server can have only the configured prefix and the direct root entry.
    private final ConcurrentHashMap<String, Asset> pages = new ConcurrentHashMap<>();

    Asset page(String basePath) throws IOException {
        var template = get("index.html");
        if (template == null) return null;
        try {
            return pages.computeIfAbsent(basePath, path -> {
                byte[] html = ConsoleAddress.rewriteHtml(versionedHtml(template.plain()), path, true);
                try {
                    return new Asset(html, gzip(html), null);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private static byte[] versionedHtml(byte[] original) {
        return LINK.matcher(new String(original, StandardCharsets.UTF_8)).replaceAll(match -> {
            var file = FILES.computeIfAbsent(match.group(1), ConsoleAssets::load);
            return file == null ? match.group() : match.group()
                    .replace(match.group(1), match.group(1) + "?" + file.query());
        }).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] gzip(byte[] bytes) throws IOException {
        var out = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(out)) { gzip.write(bytes); }
        return out.toByteArray();
    }

    static boolean acceptsGzip(String header) {
        if (header == null) return false;
        boolean wildcard = false;
        for (var token : header.split(",")) {
            var parts = token.trim().split(";", 2);
            boolean allowed = parts.length == 1 || parts[1].trim().matches("(?i)q=(?:1(?:\\.0{0,3})?|0\\.(?=\\d*[1-9])\\d{1,3})");
            if (parts[0].trim().equalsIgnoreCase("gzip")) return allowed;
            if (parts[0].trim().equals("*")) wildcard = allowed;
        }
        return wildcard;
    }
}
