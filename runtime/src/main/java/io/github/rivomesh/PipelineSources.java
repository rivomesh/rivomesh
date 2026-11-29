package io.github.rivomesh;

import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.KafkaCdcSource;
import io.github.rivomesh.cdc.NatsJetStreamCdcSource;
import io.github.rivomesh.cdc.RabbitMqQueueCdcSource;
import io.github.rivomesh.cdc.RocketMqCdcSource;
import io.github.rivomesh.cdc.PulsarCdcSource;
import io.github.rivomesh.cdc.RedisStreamsCdcSource;
import io.github.rivomesh.cdc.RabbitStreamCdcSource;
import io.github.rivomesh.cdc.ArtemisCdcSource;
import io.github.rivomesh.cdc.ClassicCdcSource;
import io.github.rivomesh.cdc.TargetProduct;
import java.util.Arrays;
import java.util.TreeSet;

/** Entry point shared by execution, preflight and validation for a configured source protocol. */
final class PipelineSources {
    private PipelineSources() {}

    static void validate(PipelineConfig config) {
        String type=config.effectiveSourceType();
        if(config.source.postgresql!=null&&!"POSTGRESQL".equals(type))
            throw new IllegalArgumentException("POSTGRESQL_OPTIONS_REQUIRE_POSTGRESQL_SOURCE");
        if(config.source.oracle!=null&&!"ORACLE".equals(type))
            throw new IllegalArgumentException("ORACLE_OPTIONS_REQUIRE_ORACLE_SOURCE");
        if(config.source.sqlserver!=null&&!"SQLSERVER".equals(type))
            throw new IllegalArgumentException("SQLSERVER_OPTIONS_REQUIRE_SQLSERVER_SOURCE");
        if(config.source.kafka!=null&&!"KAFKA".equals(type))
            throw new IllegalArgumentException("KAFKA_OPTIONS_REQUIRE_KAFKA_SOURCE");
        if(config.source.redisStreams!=null&&!"REDIS_STREAMS".equals(type))
            throw new IllegalArgumentException("REDIS_OPTIONS_REQUIRE_REDIS_STREAMS_SOURCE");
        if(config.source.pulsar!=null&&!"PULSAR".equals(type))
            throw new IllegalArgumentException("PULSAR_OPTIONS_REQUIRE_PULSAR_SOURCE");
        if (config.source.rabbitStream != null && !"RABBITMQ_STREAM".equals(type))
            throw new IllegalArgumentException("RABBIT_STREAM_OPTIONS_REQUIRE_RABBIT_SOURCE");
        if (config.source.artemis != null && !"ACTIVEMQ_ARTEMIS".equals(type))
            throw new IllegalArgumentException("ARTEMIS_OPTIONS_REQUIRE_ARTEMIS_SOURCE");
        if (config.source.classic != null && !"ACTIVEMQ_CLASSIC".equals(type))
            throw new IllegalArgumentException("CLASSIC_OPTIONS_REQUIRE_CLASSIC_SOURCE");
        if(config.source.natsJetStream!=null&&!"NATS_JETSTREAM".equals(type))
            throw new IllegalArgumentException("NATS_OPTIONS_REQUIRE_JETSTREAM_SOURCE");
        if(config.source.rabbitQueue!=null&&!"RABBITMQ_QUEUE".equals(type))
            throw new IllegalArgumentException("RABBIT_OPTIONS_REQUIRE_QUEUE_SOURCE");
        if(config.source.rocketmq!=null&&!"ROCKETMQ".equals(type))
            throw new IllegalArgumentException("ROCKETMQ_OPTIONS_REQUIRE_ROCKETMQ_SOURCE");
        switch(type){
            case "MYSQL":config.source.validateMysql(config.maxTransactionRows);break;
            case "POSTGRESQL":validatePostgres(config);break;
            case "ORACLE":OracleCdcSource.validate(config);break;
            case "SQLSERVER":SqlServerCdcSource.validate(config);break;
            case "KAFKA":KafkaCdcSource.validate(config);break;
            case "REDIS_STREAMS":RedisStreamsCdcSource.validate(config);break;
            case "PULSAR":PulsarCdcSource.validate(config);break;
            case "RABBITMQ_STREAM":RabbitStreamCdcSource.validate(config);break;
            case "ACTIVEMQ_ARTEMIS":ArtemisCdcSource.validate(config);break;
            case "ACTIVEMQ_CLASSIC":ClassicCdcSource.validate(config);break;
            case "NATS_JETSTREAM":NatsJetStreamCdcSource.validate(config);break;
            case "RABBITMQ_QUEUE":RabbitMqQueueCdcSource.validate(config);break;
            case "ROCKETMQ":RocketMqCdcSource.validate(config);break;
            default:throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
        }
    }

    static SourceAdapter open(PipelineConfig config,String generation)throws Exception {
        switch(config.effectiveSourceType()){
            case "MYSQL":return new MysqlCdcSource(config.source, new TreeSet<>(config.databases), config.maxTransactionRows, generation, config.sourceTables);
            case "POSTGRESQL":return new PostgresqlCdcSource(postgresSettings(config.source), config.pipelineId,
                    generation, config.databases, config.maxTransactionRows, JdbcConnections::open, config.sourceTables);
            case "ORACLE":return new OracleCdcSource(config,generation);
            case "SQLSERVER":return new SqlServerCdcSource(config,generation);
            case "KAFKA":return new KafkaCdcSource(config,generation);
            case "REDIS_STREAMS":return new RedisStreamsCdcSource(config,generation);
            case "PULSAR":return new PulsarCdcSource(config,generation);
            case "RABBITMQ_STREAM":return new RabbitStreamCdcSource(config,generation);
            case "ACTIVEMQ_ARTEMIS":return new ArtemisCdcSource(config,generation);
            case "ACTIVEMQ_CLASSIC":return new ClassicCdcSource(config,generation);
            case "NATS_JETSTREAM":return new NatsJetStreamCdcSource(config,generation);
            case "RABBITMQ_QUEUE":return new RabbitMqQueueCdcSource(config,generation);
            case "ROCKETMQ":return new RocketMqCdcSource(config,generation);
            default:throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
        }
    }

    private static PostgresqlCdcSource.Settings postgresSettings(Config.Source source) {
        Config.PostgresqlSource postgres = source.postgresql;
        var options = postgres == null ? null : new PostgresqlCdcSource.Options(postgres.url, postgres.publication,
                postgres.slotPrefix, postgres.failoverSlot, postgres.captureSecondaryIndexes, postgres.commonCutValidation,
                postgres.startLsn, postgres.startSlot, postgres.startSystemId, postgres.startTimeline);
        boolean singlePrimary = source.nodes != null && source.nodes.isEmpty()
                && Arrays.asList("AUTO", "SINGLE").contains(source.topology);
        return new PostgresqlCdcSource.Settings(source.clusterId, source.database, source.username, source.password,
                source.expectedVersion, singlePrimary, options);
    }

    private static void validatePostgres(PipelineConfig config) {
        String start = PostgresqlCdcSource.validate(postgresSettings(config.source), config.maxTransactionRows);
        if (start != null) config.source.postgresql.startLsn = start;
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product == null) continue;
            TargetProduct product = target.product;
            if (product != TargetProduct.POSTGRESQL && product != TargetProduct.MYSQL
                    && product != TargetProduct.OCEANBASE && !product.materialized() && !product.gaussFamily()
                    && product != TargetProduct.KINGBASE && product != TargetProduct.DM && product != TargetProduct.GBASE_8C
                    && product != TargetProduct.ORACLE && product != TargetProduct.SQLSERVER && !product.messaging()) {
                throw new IllegalStateException("POSTGRESQL_SOURCE_TARGET_PROFILE_UNAVAILABLE");
            }
        }
    }
}
