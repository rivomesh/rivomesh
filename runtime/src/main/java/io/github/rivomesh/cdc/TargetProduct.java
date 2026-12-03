package io.github.rivomesh.cdc;

/** Destination family is independent of its JDBC, confirmed-event, or batch transport. */
public enum TargetProduct {
    MYSQL,POLARDB,MARIADB,PERCONA_SERVER,TIDB,OCEANBASE,ORACLE,SQLSERVER,POSTGRESQL,GAUSS,OPENGAUSS,GAUSSDB,KINGBASE,DM,IBM_DB2,GBASE_8C,GBASE_8S,GBASE_8A,H2,RABBITMQ,RABBITMQ_STREAM,NATS_JETSTREAM,KAFKA,REDIS_STREAMS,PULSAR,ROCKETMQ,ACTIVEMQ_ARTEMIS,ACTIVEMQ_CLASSIC,EMQX,IBM_MQ,CLICKHOUSE,DORIS,HIVE,SAP_HANA,STARROCKS,GREENPLUM,CLOUDBERRY,MONGODB,REDIS,HBASE,OPENSEARCH,QDRANT,APACHE_AGE,PARQUET,PROVIDED_MESSAGE,PROVIDED_FILE,PROVIDED_NATIVE;
    @com.fasterxml.jackson.annotation.JsonCreator
    public static TargetProduct fromName(String name) { return valueOf(canonicalName(name)); }

    public static String canonicalName(String name) { return "GAUSSDB_DEVELOPER".equals(name) ? "GAUSSDB" : name; }

    public boolean gaussFamily(){return this==GAUSS||explicitGaussProduct();}
    public boolean explicitGaussProduct(){return this==OPENGAUSS||this==GAUSSDB;}
    public boolean mysqlDialect(){return this==MYSQL||mysqlVariant()||this==OCEANBASE;}
    public boolean mysqlVariant(){return this==POLARDB||this==MARIADB||this==PERCONA_SERVER||this==TIDB;}
    public boolean mppPostgres(){return this==GREENPLUM||this==CLOUDBERRY;}
    public boolean materialized(){return this==CLICKHOUSE||this==DORIS||this==HIVE||this==GBASE_8A||this==STARROCKS;}
    public boolean messaging(){return this==RABBITMQ||this==RABBITMQ_STREAM||this==NATS_JETSTREAM||this==KAFKA||this==REDIS_STREAMS||this==PULSAR||this==ROCKETMQ||this==ACTIVEMQ_ARTEMIS||this==ACTIVEMQ_CLASSIC||this==EMQX||this==IBM_MQ||this==PROVIDED_MESSAGE;}
    public boolean jdbcSink(){return !messaging()&&!materialized()&&this!=MONGODB&&this!=REDIS&&this!=HBASE&&this!=OPENSEARCH&&this!=QDRANT&&this!=APACHE_AGE&&this!=PARQUET&&this!=PROVIDED_FILE&&this!=PROVIDED_NATIVE;}
    public boolean singleMessageLog(){return this==RABBITMQ_STREAM||this==KAFKA||this==REDIS_STREAMS||this==PULSAR||this==ROCKETMQ||this==ACTIVEMQ_ARTEMIS||this==ACTIVEMQ_CLASSIC||this==EMQX||this==IBM_MQ;}
}
