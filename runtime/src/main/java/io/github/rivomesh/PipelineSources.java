package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.RedisSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import java.util.List;
import java.util.Set;
import io.github.rivomesh.cdc.EmqxCdcSource;
import io.github.rivomesh.cdc.IbmMqCdcSource;
import io.github.rivomesh.cdc.KafkaCdcSource;
import io.github.rivomesh.cdc.NatsSourceBinding;
import io.github.rivomesh.cdc.RabbitMqQueueCdcSource;
import io.github.rivomesh.cdc.RocketMqCdcSource;
import io.github.rivomesh.cdc.PulsarCdcSource;
import io.github.rivomesh.cdc.RedisKeyValueSource;
import io.github.rivomesh.cdc.RedisStreamsCdcSource;
import io.github.rivomesh.cdc.RabbitStreamCdcSource;
import io.github.rivomesh.cdc.RabbitSuperStreamCdcSource;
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
        boolean mountedFiles = PipelineFileSnapshots.selected(config);
        boolean nativeSnapshot = PipelineNativeSnapshots.selected(config);
        if (config.source.jdbc != null && !VendorJdbcSnapshotSource.supports(type) && !CatalogSnapshotSource.supports(type)
                && !"HIVE".equals(type) && !MongoSnapshotSource.TYPE.equals(type) && !RedisKeyValueSource.TYPE.equals(type) && !HBaseSnapshotSource.TYPE.equals(type) && !mountedFiles && !nativeSnapshot)
            throw new IllegalArgumentException("JDBC_OPTIONS_REQUIRE_VENDOR_SNAPSHOT_SOURCE");
        if(config.source.db2!=null&&!Db2SnapshotSource.TYPE.equals(type))
            throw new IllegalArgumentException("DB2_OPTIONS_REQUIRE_DB2_SOURCE");
        if(config.source.postgresql!=null&&!"POSTGRESQL".equals(type)&&!OpenGaussCdcSource.TYPE.equals(type)&&!GaussDbSnapshotSource.TYPE.equals(type))
            throw new IllegalArgumentException("POSTGRESQL_OPTIONS_REQUIRE_POSTGRESQL_SOURCE");
        if(config.source.gaussdbCdc!=null&&!GaussDbSnapshotSource.TYPE.equals(type))
            throw new IllegalArgumentException("GAUSSDB_CDC_OPTIONS_REQUIRE_GAUSSDB_SOURCE");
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
        if (config.source.emqx != null && !"EMQX".equals(type))
            throw new IllegalArgumentException("EMQX_OPTIONS_REQUIRE_EMQX_SOURCE");
        if (config.source.ibmMq != null && !IbmMqCdcSource.TYPE.equals(type))
            throw new IllegalArgumentException("IBM_MQ_OPTIONS_REQUIRE_IBM_MQ_SOURCE");
        if (nativeSnapshot) {
            PipelineNativeSnapshots.validateSource(config);
            return;
        }
        if (config.source.connectorKind != null && !mountedFiles)
            throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
        if (mountedFiles) {
            PipelineFileSnapshots.validateSource(config);
            return;
        }
        switch(type){
            case IbmMqCdcSource.TYPE:IbmMqCdcSource.validate(config);break;
            case "EMQX":EmqxCdcSource.validate(config);break;
            case "MYSQL":config.source.validateMysql(config.maxTransactionRows);break;
            case "POSTGRESQL":validatePostgres(config);break;
            case OpenGaussCdcSource.TYPE:OpenGaussCdcSource.validate(config);break;
            case GaussDbSnapshotSource.TYPE:
                if(config.gaussDbHistoricalStart())GaussDbCdcSource.validate(config);
                else GaussDbSnapshotSource.validate(config);
                break;
            case "ORACLE":OracleCdcSource.validate(config);break;
            case "SQLSERVER":SqlServerCdcSource.validate(config);break;
            case Db2SnapshotSource.TYPE:Db2SnapshotSource.validate(config);break;
            case "KINGBASE", "DM", "GBASE_8C", "GBASE_8S", "GREENPLUM", "CLOUDBERRY", "SAP_HANA": VendorJdbcSnapshotSource.validate(config); break;
            case "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE", "DORIS", "CLICKHOUSE", "GBASE_8A", "STARROCKS":
                CatalogSnapshotSource.validate(config);
                if (config.perconaCaptures()) config.perconaCaptureSource();
                break;
            case "HIVE":HiveSnapshotSource.validate(config);break;
            case MongoSnapshotSource.TYPE:validateMongo(config);break;
            case RedisKeyValueSource.TYPE:validateRedisSource(config);break;
            case HBaseSnapshotSource.TYPE:HBaseSnapshotSource.validate(config);break;
            case "KAFKA":KafkaCdcSource.validate(config);break;
            case "REDIS_STREAMS":RedisStreamsCdcSource.validate(config);break;
            case "PULSAR":PulsarCdcSource.validate(config);break;
            case "RABBITMQ_STREAM":RabbitStreamCdcSource.validate(config);break;
            case "ACTIVEMQ_ARTEMIS":ArtemisCdcSource.validate(config);break;
            case "ACTIVEMQ_CLASSIC":ClassicCdcSource.validate(config);break;
            case "NATS_JETSTREAM":NatsSourceBinding.validate(config);break;
            case "RABBITMQ_QUEUE":RabbitMqQueueCdcSource.validate(config);break;
            case "ROCKETMQ":RocketMqCdcSource.validate(config);break;
            default:throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
        }
    }

    static SourceAdapter open(PipelineConfig config,String generation)throws Exception {
        if (PipelineFileSnapshots.selected(config)) return PipelineFileSnapshots.openSource(config);
        if (PipelineNativeSnapshots.selected(config)) return PipelineNativeSnapshots.openSource(config);
        switch(config.effectiveSourceType()){
            case IbmMqCdcSource.TYPE:return new IbmMqCdcSource(config,generation);
            case "EMQX":return new EmqxCdcSource(config,generation);
            case "MYSQL":return new MysqlCdcSource(config.source, new TreeSet<>(config.databases), config.maxTransactionRows, generation, config.sourceTables);
            case "POSTGRESQL":return openDatabaseSource(config, generation, postgresSettings(config.source));
            case OpenGaussCdcSource.TYPE:return new OpenGaussCdcSource(config,generation);
            case GaussDbSnapshotSource.TYPE:return config.gaussDbHistoricalStart()
                    ?new GaussDbCdcSource(config,generation):new GaussDbSnapshotSource(config);
            case "ORACLE":return new OracleCdcSource(config,generation);
            case "SQLSERVER":return new SqlServerCdcSource(config,generation);
            case Db2SnapshotSource.TYPE:return new Db2SnapshotSource(config);
            case "KINGBASE", "DM", "GBASE_8C", "GBASE_8S", "GREENPLUM", "CLOUDBERRY", "SAP_HANA": return new VendorJdbcSnapshotSource(config);
            case "PERCONA_SERVER":
                if (config.perconaCaptures()) return new MysqlCdcSource(config.perconaCaptureSource(),
                        new TreeSet<>(config.databases), config.maxTransactionRows, generation, config.sourceTables);
                return CatalogSnapshotSource.openSnapshot(config);
            case "POLARDB", "MARIADB", "TIDB", "OCEANBASE", "DORIS", "CLICKHOUSE", "GBASE_8A", "STARROCKS": return CatalogSnapshotSource.openSnapshot(config);
            case "HIVE":return new HiveSnapshotSource(config);
            case MongoSnapshotSource.TYPE:return openDatabaseSource(config, generation, mongoSettings(config));
            case RedisKeyValueSource.TYPE:return openDatabaseSource(config, generation, redisSettings(config));
            case HBaseSnapshotSource.TYPE:return new HBaseSnapshotSource(config);
            case "KAFKA":return new KafkaCdcSource(config,generation);
            case "REDIS_STREAMS":return new RedisStreamsCdcSource(config,generation);
            case "PULSAR":return new PulsarCdcSource(config,generation);
            case "RABBITMQ_STREAM":return config.source.rabbitStream.superStreamPartitions == 0
                    ? new RabbitStreamCdcSource(config,generation) : new RabbitSuperStreamCdcSource(config,generation);
            case "ACTIVEMQ_ARTEMIS":return new ArtemisCdcSource(config,generation);
            case "ACTIVEMQ_CLASSIC":return new ClassicCdcSource(config,generation);
            case "NATS_JETSTREAM":return NatsSourceBinding.open(config,generation);
            case "RABBITMQ_QUEUE":return new RabbitMqQueueCdcSource(config,generation);
            case "ROCKETMQ":return new RocketMqCdcSource(config,generation);
            default:throw new IllegalArgumentException("SOURCE_ADAPTER_UNAVAILABLE");
        }
    }

    static void checkSnapshotReads(SourceAdapter source, List<TableSchema> tables) throws Exception {
        for (var table : tables) try (var scan = source.snapshot(table)) { scan.next(1); }
    }

    private static MongoSnapshotSource.Settings mongoSettings(PipelineConfig config) {
        var source = config.source;
        boolean singlePrimary = source.nodes != null && source.nodes.isEmpty()
                && Arrays.asList("AUTO", "SINGLE").contains(source.topology);
        return new MongoSnapshotSource.Settings(source.clusterId, source.jdbc == null ? null : source.jdbc.url,
                source.username, source.password, config.databases, config.sourceTables,
                singlePrimary, !config.onlySnapshots(), config.maxTransactionRows);
    }

    private static void validateMongo(PipelineConfig config) {
        DatabaseSources.validate(MongoSnapshotSource.TYPE, mongoSettings(config), config.maxTransactionRows);
        if (config.targets.stream().anyMatch(target -> target != null
                && target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY))
            throw new IllegalArgumentException("MONGODB_SOURCE_BASELINE_REQUIRED");
        if (!config.onlySnapshots() && config.maxTransactionRows < 1)
            throw new IllegalArgumentException("MONGODB_SOURCE_CONFIGURATION_INVALID");
        if (config.targets.stream().anyMatch(target -> target == null || target.product != TargetProduct.POSTGRESQL))
            throw new IllegalArgumentException("MONGODB_SOURCE_POSTGRESQL_TARGET_REQUIRED");
    }

    private static void validateRedisSource(PipelineConfig config) {
        DatabaseSources.validate(RedisKeyValueSource.TYPE, redisSettings(config), config.maxTransactionRows);
        if (config.targets.stream().anyMatch(target -> target == null || target.product != TargetProduct.POSTGRESQL
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_ONLY
                || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("REDIS_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }

    private static RedisSourceProvider.Settings redisSettings(PipelineConfig config) {
        var source = config.source;
        var connection = source.jdbc == null ? null : new RedisKeyValueSource.Settings(source.clusterId, source.jdbc.url,
                source.username, source.password, source.expectedVersion);
        boolean standalone = source.nodes != null && source.nodes.isEmpty()
                && Arrays.asList("AUTO", "SINGLE").contains(source.topology);
        return new RedisSourceProvider.Settings(connection, standalone, config.databases, config.sourceTables);
    }

    static SourceAdapter openRedisSource(PipelineConfig config) throws Exception {
        return openDatabaseSource(config, null, redisSettings(config));
    }

    private static SourceAdapter openDatabaseSource(PipelineConfig config, String generation, Object settings) throws Exception {
        return DatabaseSources.open(config.effectiveSourceType(), settings,
                new DatabaseSourceProvider.Context(config.pipelineId, generation, config.maxTransactionRows,
                        config.databases, config.sourceTables, JdbcConnections::open));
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
        String start = DatabaseSources.validate("POSTGRESQL", postgresSettings(config.source), config.maxTransactionRows);
        if (start != null) config.source.postgresql.startLsn = start;
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product == null) continue;
            TargetProduct product = target.product;
            if (product != TargetProduct.POSTGRESQL && product != TargetProduct.MYSQL
                    && product != TargetProduct.OCEANBASE && !product.mysqlVariant() && !product.materialized() && !product.gaussFamily()
                    && product != TargetProduct.KINGBASE && product != TargetProduct.DM && product != TargetProduct.GBASE_8C
                    && product != TargetProduct.ORACLE && product != TargetProduct.SQLSERVER
                    && product != TargetProduct.IBM_DB2 && product != TargetProduct.MONGODB && product != TargetProduct.REDIS && !target.providedNative() && product != TargetProduct.PARQUET && !target.providedFile() && !product.mppPostgres() && !product.messaging()) {
                throw new IllegalStateException("POSTGRESQL_SOURCE_TARGET_PROFILE_UNAVAILABLE");
            }
        }
    }
}
