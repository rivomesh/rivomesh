package io.github.rivomesh;

import java.sql.Connection;
import java.util.function.Function;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Config {
    private Config() {}

    public static final class Source {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String type;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String connectorKind;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String expectedVersion;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public PostgresqlSource postgresql;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public GaussDbCdc gaussdbCdc;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public OracleSource oracle;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public SqlServerSource sqlserver;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Db2Source db2;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public JdbcSource jdbc;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public KafkaSource kafka;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RedisStreamsSource redisStreams;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public PulsarSource pulsar;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public NatsJetStreamSource natsJetStream;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RabbitQueueSource rabbitQueue;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public EmqxSource emqx;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public IbmMqSource ibmMq;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RocketMqSource rocketmq;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RabbitStreamSource rabbitStream;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ArtemisSource artemis;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ClassicSource classic;
        public String host = "127.0.0.1";
        public int port = 3306;
        public String database;
        public String username;
        public String password;
        public String clusterId = "default";
        public String topology = "AUTO";
        public java.util.List<Endpoint> nodes = new java.util.ArrayList<>();
        public long healthCheckMillis = 5000;
        public long binlogIdleTimeoutMillis = 30000;
        public long serverId = 910001;
        public String sslMode = "DISABLED";
        public String jdbcOptions = "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&zeroDateTimeBehavior=EXCEPTION&connectTimeout=10000&socketTimeout=60000";

        public java.util.List<Endpoint> endpoints() {
            return nodes.isEmpty() ? java.util.List.of(new Endpoint(host, port)) : nodes;
        }

        void validateMysql(int maxTransactionRows) {
            if (nodes == null) throw new IllegalArgumentException("候选地址列表不能为空");
            required(host, "source.host");
            required(username, "source.username");
            required(clusterId, "source.clusterId");
            if (expectedVersion != null && !expectedVersion.matches("[1-9][0-9]{0,2}\\.(0|[1-9][0-9]{0,2})(\\.(0|[1-9][0-9]{0,3}))?"))
                throw new IllegalArgumentException("SOURCE_VERSION_PROFILE_INVALID");
            if (clusterId.length() > 128 || healthCheckMillis < 100 || binlogIdleTimeoutMillis < 3000)
                throw new IllegalArgumentException("源健康检查配置无效");
            if (!java.util.Arrays.asList("AUTO", "ASYNC", "GROUP_REPLICATION").contains(topology))
                throw new IllegalArgumentException("source.topology 必须为 AUTO、ASYNC 或 GROUP_REPLICATION");
            var addresses = new java.util.HashSet<String>();
            for (Endpoint endpoint : endpoints()) {
                if (endpoint == null) throw new IllegalArgumentException("源节点地址无效或重复");
                required(endpoint.host, "source.nodes.host");
                if (endpoint.port < 1 || endpoint.port > 65535 || !addresses.add(endpoint.toString()))
                    throw new IllegalArgumentException("源节点地址无效或重复");
            }
            if (maxTransactionRows < 1 || port < 1 || port > 65535 || serverId < 1 || serverId > 4294967295L)
                throw new IllegalArgumentException("任务配置数值超出范围");
            com.github.shyiko.mysql.binlog.network.SSLMode.valueOf(sslMode);
        }
    }

    public static final class KafkaSource {
        public java.util.List<String> bootstrapServers = new java.util.ArrayList<>();
        public String topic, groupId;
        public String start = "EARLIEST";
        public String securityProtocol = "PLAINTEXT", saslMechanism = "PLAIN";
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String tlsTrustCertsFilePath;
    }

    public static final class RedisStreamsSource {
        public String url, stream, groupId;
        public String start = "EARLIEST";
    }

    public static final class PulsarSource {
        public String url, adminUrl, cluster, topic, subscription, listenerName, tlsTrustCertsFilePath;
    }

    public static final class NatsJetStreamSource {
        public String url, stream, durable;
        public String start = "EARLIEST";
        public java.util.List<String> endpoints = new java.util.ArrayList<>();
    }

    public static final class IbmMqSource {
        public String url;
        public String queue;
        public int maxMessageBytes = 256 * 1024;
    }
    public static final class EmqxSource {
        public String url;
        public String topic;
        public int maxMessageBytes = 256 * 1024;
        public int sessionExpirySeconds = 86400;
    }
    public static final class RabbitQueueSource {
        public String url, adminUrl, queue;
    }

    public static final class RocketMqSource {
        public String url, cluster, broker, topic, groupId;
        public String start = "EARLIEST";
        public java.util.List<String> endpoints = new java.util.ArrayList<>();
    }

    public static final class RabbitStreamSource {
        public String host, stream, consumer;
        public String vhost = "/";
        public int port = 5552, maxMessageBytes = 256 * 1024;
        public boolean tls;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public int superStreamPartitions;
        public java.util.List<String> additionalEndpoints = new java.util.ArrayList<>();
    }

    public static final class ArtemisSource {
        public String url, queue, brokerName;
        public int maxMessageBytes = 256 * 1024;
    }

    public static final class ClassicSource {
        public String url, adminUrl, queue, brokerName;
        public int maxMessageBytes = 256 * 1024;
    }

    public static final class PostgresqlSource {
        public String url,publication;
        public String slotPrefix="rivomesh";
        public boolean failoverSlot;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean captureSecondaryIndexes;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean commonCutValidation;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String startLsn,startSlot,startSystemId,startTimeline;
    }

    public static final class GaussDbCdc {
        public String profile, slot, startLsn;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String nodeName, startCsn;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Integer replicationPort;
    }

    public static final class JdbcSource {
        public String url;
    }

    public static final class Db2Source {
        public String url;
    }

    public static final class SqlServerSource {
        public String url;
        public java.util.List<String> tables = new java.util.ArrayList<>();
        public String fenceTable = "dbo.rivomesh_cdc_fence";
        public long snapshotTimeoutMillis = 60000;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String startLsn, startDatabaseGuid;
    }

    public static final class OracleSource {
        public OracleEndpoint root,pdb;
        public java.util.List<String> tables=new java.util.ArrayList<>();
        public long archivePollMillis=2000;
        public boolean allowVirtualNumericColumns;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String archiveDictionaryStartScn,startCut,startScn;
    }

    public static final class OracleEndpoint {
        public String url,username,password;
        private transient Function<String,String> environment=System::getenv;

        void environment(Function<String,String> lookup) { environment=lookup; }

        Connection connect()throws Exception{
            String endpoint=env(url,environment),user=env(username,environment);
            if(!OracleJdbcAddress.isValid(endpoint))
                throw new IllegalArgumentException("ORACLE_THIN_SERVICE_URL_REQUIRED");
            if(user==null||user.trim().isEmpty())throw new IllegalArgumentException("ORACLE_USER_REQUIRED");
            return JdbcConnections.open("oracle.jdbc.OracleDriver",OracleTcpsAddress.withRequiredIdentity(endpoint),user,env(password,environment));
        }
    }

    public static final class Endpoint {
        public String host;
        public int port = 3306;
        public Endpoint() {}
        public Endpoint(String host, int port) { this.host = host; this.port = port; }
        @Override public String toString() { return host + ":" + port; }
    }

    static String env(String value, Function<String,String> environment) {
        if (value == null) return null;
        Matcher matcher = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}").matcher(value);
        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String replacement = environment.apply(matcher.group(1));
            if (replacement == null) throw new IllegalArgumentException("未设置环境变量: " + matcher.group(1));
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private static void required(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("缺少配置: " + name);
    }
}
