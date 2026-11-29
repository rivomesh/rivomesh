package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.network.DefaultSSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import io.github.rivomesh.Model.Position;
import java.sql.*;
import java.util.Locale;

public final class MysqlSource {
    private final Config.Source source;
    private final Config.Endpoint endpoint;
    private final SourceSelector.Probe expected;
    MysqlSource(Config.Source source) {
        this(source, new Config.Endpoint(source.host, source.port), null);
    }
    MysqlSource(Config.Source source, Config.Endpoint endpoint, SourceSelector.Probe expected) {
        this.source = source;
        this.endpoint = endpoint;
        this.expected = expected;
    }
    Config.Endpoint endpoint() { return endpoint; }
    String identity() { return expected == null ? null : expected.uuid; }
    long serverId() { return expected == null ? 0 : expected.serverId; }
    boolean isKnownNonGroupWriter() { return expected != null && !expected.groupMember; }
    String groupIdentity() { return expected == null || expected.groupId == null ? null : expected.groupId.toLowerCase(Locale.ROOT); }

    BinaryLogClient binlogClient() {
        BinaryLogClient client = new BinaryLogClient(endpoint.host, endpoint.port, source.username, source.password);
        SSLMode mode = SSLMode.valueOf(source.sslMode);
        client.setSSLMode(mode);
        if (mode == SSLMode.VERIFY_CA || mode == SSLMode.VERIFY_IDENTITY) {
            // Use the JDK's enabled TLS protocols and default trust managers for verified connections.
            client.setSslSocketFactory(new DefaultSSLSocketFactory("TLS"));
        }
        return client;
    }

    public Connection connect() throws SQLException {
        String url = "jdbc:mysql://" + endpoint.host + ":" + endpoint.port + "/?" + source.jdbcOptions;
        Connection c = JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, source.username, source.password);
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

    public Position position() throws SQLException {
        try (Connection c = connect()) { return position(c); }
    }

    Position position(Connection connection) throws SQLException {
        try (Statement s = connection.createStatement()) {
            ResultSet status;
            try { status = s.executeQuery("SHOW BINARY LOG STATUS"); }
            catch (SQLException e) {
                if (!"42000".equals(e.getSQLState())) throw e;
                status = s.executeQuery("SHOW MASTER STATUS");
            }
            try (ResultSet rs = status) {
                if (!rs.next()) throw new IllegalStateException("无法获取源 binlog 位点");
                Position position = new Position(rs.getString(1), rs.getLong(2));
                position.gtidSet = Gtids.parse(rs.getString(5)).toString();
                position.sourceUuid = identity() == null ? "" : identity();
                return position;
            }
        }
    }
}
