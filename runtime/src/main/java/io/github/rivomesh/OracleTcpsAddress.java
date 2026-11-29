package io.github.rivomesh;

import java.security.cert.CertificateException;
import java.sql.SQLException;
import java.util.regex.Pattern;
import javax.net.ssl.SSLException;

/** Oracle Thin TCPS with one server, a JVM-managed trust store, and explicit server identity matching. */
public final class OracleTcpsAddress {
    private static final String PREFIX = "jdbc:oracle:thin:@tcps://";
    private static final String IDENTITY_OPTIONS = "?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false";
    private static final String DNS_LABEL = "[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?";
    private static final Pattern ADDRESS = Pattern.compile(Pattern.quote(PREFIX)
            + "((?:" + DNS_LABEL + "\\.){0,126}" + DNS_LABEL + "):([1-9][0-9]{0,4})/"
            + "[A-Za-z0-9][A-Za-z0-9._-]*" + Pattern.quote(IDENTITY_OPTIONS));

    private OracleTcpsAddress() {}

    public static boolean isTcps(String url) {
        return url != null && url.startsWith(PREFIX);
    }

    /** Accepts the short registry form while leaving the strict persisted and worker format unchanged. */
    public static String withRequiredIdentity(String url) {
        if (!isTcps(url) || isValid(url)) return url;
        String canonical = url + IDENTITY_OPTIONS;
        return isValid(canonical) ? canonical : url;
    }

    public static boolean tlsRejected(SQLException failure) {
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < 12; depth++, cause = cause.getCause()) {
            if (cause instanceof SSLException || cause instanceof CertificateException
                    || cause instanceof SQLException sql && sql.getErrorCode() == 29024
                    || oracleNetCertificateFailure(cause)) return true;
        }
        return false;
    }

    private static boolean oracleNetCertificateFailure(Throwable cause) {
        if (!cause.getClass().getName().equals("oracle.net.ns.NetException")) return false;
        try {
            int code = (Integer) cause.getClass().getMethod("getErrorNumber").invoke(cause);
            // Oracle Net exposes these certificate checks even when JDBC wraps them as generic I/O errors.
            return switch (code) {
                case 405, 409, 411, 416, 417 -> true;
                default -> false;
            };
        } catch (ReflectiveOperationException | SecurityException unavailable) {
            return false;
        }
    }

    public static boolean isValid(String url) {
        if (url == null) return false;
        var match = ADDRESS.matcher(url);
        if (!match.matches()) return false;
        String host = match.group(1);
        return host.length() <= 253 && host.chars().anyMatch(Character::isLetter)
                && Integer.parseInt(match.group(2)) <= 65535;
    }
}
