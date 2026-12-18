package io.github.rivomesh.platform;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** The configured browser address separates the HTTP origin from the application path. */
record ConsoleAddress(String origin, String path) {
    private static final Pattern PREFIX = Pattern.compile("(?:/[A-Za-z0-9._~-]+)*");
    private static final Pattern LOCAL_HTML_LINK = Pattern.compile("(\\s(?:href|src)=\")/(?!/)");

    static ConsoleAddress parse(String value, boolean secureCookie) {
        var uri = webUri(value);
        if (uri == null || !(secureCookie ? "https" : "http").equals(uri.getScheme()))
            throw invalid();
        String path = uri.getRawPath();
        if (path.endsWith("/")) path = path.substring(0, path.length() - 1);
        if (!PREFIX.matcher(path).matches() || java.util.Arrays.stream(path.split("/"))
                .anyMatch(segment -> segment.equals(".") || segment.equals("..")))
            throw invalid();
        // Browser Origin headers omit default ports and lowercase hostnames.
        int port = uri.getPort();
        String suffix = port == -1 || port == (secureCookie ? 443 : 80) ? "" : ":" + port;
        return new ConsoleAddress(uri.getScheme() + "://" + uri.getHost().toLowerCase(java.util.Locale.ROOT) + suffix, path);
    }

    static URI webUri(String value) {
        if (value == null || value.isEmpty() || value.length() > 1024
                || !value.chars().allMatch(c -> c >= 33 && c <= 126)) return null;
        try {
            var uri = URI.create(value);
            String scheme = uri.getScheme();
            int port = uri.getPort();
            return uri.getHost() != null && !uri.getRawAuthority().endsWith(":") && ("https".equals(scheme) || "http".equals(scheme))
                    && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                    && (port == -1 || port > 0 && port <= 65535) ? uri : null;
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    // Never resolve host names or trust forwarded headers for a direct browser entry.
    static String directOrigin(PlatformConfig.Sessions config, String authority) {
        if (!config.allowDirectAccess || authority == null || config.publicOrigin == null) return null;
        var uri = webUri((config.secureCookie ? "https://" : "http://") + authority);
        if (uri == null || !uri.getRawPath().isEmpty()) return null;
        String host = uri.getHost();
        if (!host.equalsIgnoreCase("localhost") && !(host.startsWith("[") && !host.contains("%"))) {
            String[] octets = host.split("[.]", -1);
            if (octets.length != 4) return null;
            for (String value : octets) {
                if (!value.matches("0|[1-9][0-9]{0,2}") || Integer.parseInt(value) > 255) return null;
            }
        }
        String candidate = parse(uri.toString(), config.secureCookie).origin();
        return candidate.equals(config.publicAddress().origin()) ? null : candidate;
    }

    String publicUrl(String route) {
        return origin + path + route;
    }

    static String cookieName(String kind, boolean secure, String path) {
        String prefix = secure ? path.isEmpty() ? "__Host-rivomesh-" : "__Secure-rivomesh-" : "rivomesh-dev-";
        return path.isEmpty() ? prefix + kind : prefix + kind + "-" + AccountDirectory.hash(path).substring(0, 16);
    }

    static byte[] rewriteHtml(byte[] body, String path, boolean console) {
        if (path.isEmpty()) return body;
        String html = new String(body, StandardCharsets.UTF_8);
        html = LOCAL_HTML_LINK.matcher(html).replaceAll("$1" + path + "/");
        if (console)
            html = html.replace("<head>", "<head>\n  <meta name=\"rivomesh-base-path\" content=\"" + path + "\">");
        return html.getBytes(StandardCharsets.UTF_8);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("SESSION_ORIGIN_INVALID");
    }
}
