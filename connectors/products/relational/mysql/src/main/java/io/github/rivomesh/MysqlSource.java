package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.network.DefaultSSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import java.sql.*;
import java.util.Locale;

public final class MysqlSource {
    private final MysqlCaptureSettings source;
    private final MysqlCaptureSettings.Endpoint endpoint;
    private final SourceSelector.Probe expected;
    MysqlSource(MysqlCaptureSettings source) {
        this(source, new MysqlCaptureSettings.Endpoint(source.host(), source.port()), null);
    }
    MysqlSource(MysqlCaptureSettings source, MysqlCaptureSettings.Endpoint endpoint, SourceSelector.Probe expected) {
        this.source = source;
        this.endpoint = endpoint;
        this.expected = expected;
    }
    MysqlCaptureSettings.Endpoint endpoint() { return endpoint; }
    String identity() { return expected == null ? null : expected.uuid; }
    long serverId() { return expected == null ? 0 : expected.serverId; }
    boolean isKnownNonGroupWriter() { return expected != null && !expected.groupMember; }
    String groupIdentity() { return expected == null || expected.groupId == null ? null : expected.groupId.toLowerCase(Locale.ROOT); }

    BinaryLogClient binlogClient() throws SQLException {
        BinaryLogClient client = new BinaryLogClient(endpoint.host(), endpoint.port(), source.username(), source.password());
        var trust = source.jdbc().managedSslSocketFactory(url());
        if (trust != null) {
            client.setSSLMode(SSLMode.VERIFY_IDENTITY);
            client.setSslSocketFactory(socket -> {
                try {
                    var tls = (javax.net.ssl.SSLSocket) trust.createSocket(socket, endpoint.host(), endpoint.port(), true);
                    var parameters = tls.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    tls.setSSLParameters(parameters);
                    return tls;
                } catch (java.io.IOException failure) {
                    var wrapped = new java.net.SocketException("MYSQL_BINLOG_TLS_SOCKET_FAILED");
                    wrapped.initCause(failure);
                    throw wrapped;
                }
            });
            return client;
        }
        SSLMode mode = SSLMode.valueOf(source.sslMode());
        client.setSSLMode(mode);
        if (mode == SSLMode.VERIFY_CA || mode == SSLMode.VERIFY_IDENTITY) {
            // Use the JDK's enabled TLS protocols and default trust managers for verified connections.
            client.setSslSocketFactory(new DefaultSSLSocketFactory("TLS"));
        }
        return client;
    }

    private String url() {
        return "jdbc:mysql://" + endpoint.host() + ":" + endpoint.port() + "/?" + source.jdbcOptions();
    }

    public Connection connect() throws SQLException {
        Connection c = source.jdbc().open("com.mysql.cj.jdbc.Driver", url(), source.username(), source.password(), java.util.Map.of());
        try (Statement statement = c.createStatement()) {
            statement.execute("SET time_zone = '+00:00'");
            if (expected != null) try (ResultSet rs = statement.executeQuery("SELECT @@global.server_uuid,@@global.read_only,@@global.super_read_only")) {
                rs.next();
                if (!expected.uuid.equals(rs.getString(1)) || rs.getBoolean(2) || rs.getBoolean(3))
                    throw new SQLTransientConnectionException("源节点角色或连接后端发生变化，重新发现主库", "08006");
            }
        }
        catch (SQLException e) { c.close(); throw e; }
        return c;
    }

    public MysqlBinlogPosition position() throws SQLException {
        try (Connection c = connect()) { return position(c); }
    }

    MysqlBinlogPosition position(Connection connection) throws SQLException {
        try (Statement s = connection.createStatement()) {
            ResultSet status;
            try { status = s.executeQuery("SHOW BINARY LOG STATUS"); }
            catch (SQLException e) {
                if (!"42000".equals(e.getSQLState())) throw e;
                status = s.executeQuery("SHOW MASTER STATUS");
            }
            try (ResultSet rs = status) {
                if (!rs.next()) throw new IllegalStateException("无法获取源 binlog 位点");
                MysqlBinlogPosition position = new MysqlBinlogPosition(rs.getString(1), rs.getLong(2));
                position.gtidSet = Gtids.parse(rs.getString(5)).toString();
                position.sourceUuid = identity() == null ? "" : identity();
                return position;
            }
        }
    }
}
