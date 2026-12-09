package io.github.rivomesh;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Oracle Thin addresses accepted by both saved connections and synchronization workers. */
public final class OracleJdbcAddress {
    private static final String PREFIX = "jdbc:oracle:thin:@";
    private static final String HOST = "(?:[A-Za-z0-9][A-Za-z0-9._-]*|\\[[0-9A-Fa-f:]+\\])";
    private static final Pattern ADDRESS = Pattern.compile("(" + HOST + ")(?::([1-9][0-9]{0,4}))?");
    private static final Pattern SID = Pattern.compile(HOST + ":([1-9][0-9]{0,4}):[A-Za-z0-9][A-Za-z0-9._-]*");
    private static final Pattern SERVICE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");
    private static final Set<String> TCP_OPTIONS = Set.of(
            "connect_timeout", "transport_connect_timeout", "retry_count", "retry_delay");

    private record HostPort(String host, String port) {}
    private record Service(String name, List<HostPort> addresses, Map<String,String> settings) {}

    private OracleJdbcAddress() {}

    public static boolean isValid(String url) {
        if (url == null || !url.startsWith(PREFIX) || url.length() > 4096) return false;
        if (OracleTcpsAddress.isTcps(url)) return OracleTcpsAddress.isValid(OracleTcpsAddress.withRequiredIdentity(url));
        var sid = SID.matcher(url.substring(PREFIX.length()));
        return sid.matches() ? validPort(sid.group(1)) : service(url) != null;
    }

    /** A descriptor keeps the configured TCP route order across Oracle Thin versions. */
    static String forDriver(String url) {
        if (OracleTcpsAddress.isTcps(url)) return OracleTcpsAddress.withRequiredIdentity(url);
        if (url == null || !url.startsWith(PREFIX) || url.length() > 4096) return url;
        Service service = service(url);
        if (service == null || url.startsWith(PREFIX+"//") && service.settings.isEmpty() && service.addresses.size()==1)
            return url;
        StringBuilder descriptor = new StringBuilder(PREFIX).append("(DESCRIPTION=");
        service.settings.forEach((key,value) -> descriptor.append('(').append(key.toUpperCase(Locale.ROOT))
                .append('=').append(value).append(')'));
        descriptor.append("(ADDRESS_LIST=(FAILOVER=ON)(LOAD_BALANCE=OFF)");
        for (HostPort address : service.addresses) descriptor.append("(ADDRESS=(PROTOCOL=TCP)(HOST=")
                .append(address.host).append(")(PORT=").append(address.port).append("))");
        return descriptor.append(")(CONNECT_DATA=(SERVICE_NAME=").append(service.name).append(")))").toString();
    }

    private static Service service(String url) {
        String address = url.substring(PREFIX.length());
        if (address.startsWith("tcp://")) address=address.substring(4);
        if (!address.startsWith("//")) return null;
        int slash = address.indexOf('/', 2);
        if (slash < 0) return null;
        String[] endpoints = address.substring(2, slash).split(",", -1);
        if (endpoints.length > 16) return null;
        var hosts = new ArrayList<HostPort>();
        for (String endpoint : endpoints) {
            var host = ADDRESS.matcher(endpoint);
            if (!host.matches() || host.group(1).length() > 253 || !validPort(host.group(2))) return null;
            hosts.add(new HostPort(host.group(1),host.group(2)==null?"1521":host.group(2)));
        }
        String[] service = address.substring(slash + 1).split("\\?", 2);
        if (!SERVICE.matcher(service[0]).matches()) return null;
        var settings = new LinkedHashMap<String,String>();
        if (service.length==2) for (String entry : service[1].split("&", -1)) {
            String[] item = entry.split("=", 2);
            if (item.length != 2 || !TCP_OPTIONS.contains(item[0]) || !item[1].matches("[0-9]{1,4}")
                    || settings.putIfAbsent(item[0],item[1])!=null) return null;
        }
        return new Service(service[0],hosts,settings);
    }

    private static boolean validPort(String port) {
        return port == null || Integer.parseInt(port) <= 65535;
    }
}
