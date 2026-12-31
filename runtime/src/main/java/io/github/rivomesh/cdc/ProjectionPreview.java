package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConversionPlan;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Bounded plan of routed business columns and message DTO fields from the runtime mappings. */
public final class ProjectionPreview {
    private static final int MAX_BYTES = 24 * 1024;
    private static final int MAX_TABLES = 64;
    private static final int MAX_COLUMNS = 64;

    private ProjectionPreview() {}

    public static Map<String, Object> inspect(List<PipelineConfig.Target> targets, List<TableSchema> sourceTables) {
        return inspect(targets, sourceTables, null);
    }

    public static Map<String, Object> inspect(List<PipelineConfig.Target> targets, List<TableSchema> sourceTables,
                                              String sourceProduct) {
        return inspect(targets, sourceProduct, ignored -> sourceTables, false);
    }

    public static Map<String,Object> inspect(PipelineConfig config, List<TableSchema> tables) {
        return inspect(config,tables,config.fidelityPlan != null);
    }

    public static Map<String,Object> inspect(PipelineConfig config, List<TableSchema> tables, boolean negotiated) {
        return inspect(config.targets, config.effectiveSourceType(), config.destinationTables(tables), negotiated);
    }

    private static Map<String,Object> inspect(List<PipelineConfig.Target> targets, String sourceProduct,
                                              java.util.function.Function<String,List<TableSchema>> destinationTables, boolean negotiated) {
        var result = new LinkedHashMap<String, Object>();
        var tables = new ArrayList<Map<String, Object>>();
        result.put("tables", tables);
        if (targets.stream().anyMatch(target -> target.product.messaging())) result.put("messageEnvelope", messageEnvelope());
        result.put("truncated", false);
        int remaining = MAX_BYTES - bytes(result);
        boolean truncated = false;
        targets: for (var target : targets) {
            TableRouting routing = target.routing();
            for (TableSchema table : destinationTables.apply(target.id)) {
                var destination = routing.resolve(table);
                if (destination == null) continue;
                if (tables.size() == MAX_TABLES) {
                    truncated = true;
                    break targets;
                }
                var plan = conversion(target, table, routing, destination, sourceProduct, negotiated);
                var columns = new ArrayList<Map<String, Object>>();
                var row = table(target, table, routing, destination);
                row.put("sourceSchemaVersion", plan.source().version());
                row.put("conversionPlanVersion", plan.version());
                row.put("conversionPlanSha256", plan.digest());
                row.put("columns", columns);
                row.put("columnsTruncated", true);
                int used = bytes(row) + 1;
                if (used > remaining) {
                    truncated = true;
                    break targets;
                }
                for (int i = 0; i < table.columns.size() && i < MAX_COLUMNS; i++) {
                    var planned = column(table.columns.get(i), plan.columns().get(i));
                    int size = bytes(planned) + 1;
                    if (size > remaining - used) break;
                    columns.add(planned);
                    used += size;
                }
                if (columns.size() == table.columns.size()) row.remove("columnsTruncated");
                else truncated = true;
                tables.add(row);
                remaining -= bytes(row) + 1;
            }
        }
        result.put("truncated", truncated);
        return result;
    }

    public static ConversionPlan conversion(PipelineConfig.Target target, TableSchema table, TableRouting routing,
                                            TableRouting.Destination destination, String sourceProduct) {
        return conversion(target,table,routing,destination,sourceProduct,false);
    }

    public static ConversionPlan conversion(PipelineConfig.Target target, TableSchema table, TableRouting routing,
                                            TableRouting.Destination destination, String sourceProduct, boolean negotiated) {
        String wireProduct = target.product == TargetProduct.PROVIDED_CATALOG || StatefulTargets.supports(target.productId())
                || SnapshotFiles.legacy(target.productId())
                || target.product == TargetProduct.PROVIDED_LEGACY_MESSAGE || target.product.genericJdbcProduct()
                ? target.productId() : target.product.wireId();
        var analytical = AnalyticalTargets.find(target.productId());
        if (analytical != null && !analytical.providerEngine()) wireProduct = analytical.engineId();
        var profile = target.typeProfile(sourceProduct,negotiated);
        var uniqueness = negotiated && profile != null && target.nativeTypeProfile == null
                ? JdbcSink.UniquePolicy.PRESERVE : target.uniquePolicy;
        return TargetConversion.plan(target.id, target.product, wireProduct, uniqueness, routing, table, destination, target.jdbcPolicy(),
                analytical, target.providedNative() ? NativeSnapshots.require(target.productId()) : null,
                target.preserveNativeTypes, profile, sourceProduct);
    }

    private static Map<String, Object> table(PipelineConfig.Target target, TableSchema source, TableRouting routing,
                                              TableRouting.Destination destination) {
        var row = new LinkedHashMap<String, Object>();
        var product = target.product;
        row.put("target", target.id);
        row.put("product", target.productId());
        row.put("sourceDatabase", source.database);
        row.put("sourceSchema", Objects.toString(source.schema, ""));
        row.put("sourceTable", source.name);
        row.put("targetNamespace", destination.namespace());
        row.put("targetTable", destination.table());
        if (product.messaging()) {
            row.put("kind", "MESSAGE_IMAGES");
            row.put("channel", MessageSink.channel(destination.namespace(), source, destination.table()));
        } else if (StatefulTargets.supports(target.productId())) {
            var provider = StatefulTargets.require(target.productId());
            row.put("kind", switch (provider.profile().kind()) {
                case KEY_VALUE -> "KEY_VALUE_COLUMNS";
                case DOCUMENT -> "DOCUMENT_COLUMNS";
            });
            try { provider.validateTable(target.statefulSettings(null, null), source); }
            catch (IllegalArgumentException blocked) { row.put("reason", TargetConversion.reason(blocked)); }
        } else if (target.providedFile()) {
            var provider = SnapshotFiles.require(target.productId()).provider();
            row.put("kind", provider.projectionKind(source).name());
            var settings = target.fileSettings(null);
            try {
                provider.validateTable(settings, source);
                row.put("targetTable", provider.outputName(settings, source));
            } catch (IllegalArgumentException blocked) {
                row.put("reason", TargetConversion.reason(blocked));
            }
        } else if (target.providedNative()) {
            row.put("kind", "DOCUMENT_COLUMNS");
            var provider = NativeSnapshots.require(target.productId());
            var settings = target.nativeSettings(null);
            row.put("targetTable", provider.outputName(settings, source));
            try { provider.validateTable(settings, source); }
            catch (IllegalArgumentException blocked) { row.put("reason", TargetConversion.reason(blocked)); }
        } else if (product.materialized()) {
            row.put("kind", "MATERIALIZED_COLUMNS");
            if (CatalogSnapshots.hasCatalogTargetProfile(target.productId())) {
                try {
                    CatalogSnapshots.target(target.productId()).businessIdentifier(destination.table());
                } catch (IllegalArgumentException blocked) {
                    row.put("reason", TargetConversion.reason(blocked));
                }
            }
            if (AnalyticalTargets.legacy(target.productId())) {
                try {
                    row.put("targetNamespace", AnalyticalTargets.operations(target.productId()).businessIdentifier(destination.namespace()));
                    row.put("targetTable", AnalyticalTargets.operations(target.productId()).businessIdentifier(destination.table()));
                } catch (IllegalArgumentException blocked) {
                    row.put("reason", TargetConversion.reason(blocked));
                }
            }
        } else row.put("kind", "JDBC_COLUMNS");

        var shards = routing.shards(source);
        var bucket = routing.bucket(source);
        if (shards != null) {
            row.put("shardKind", LegacyJdbcOperations.name("hashShardKind", "HASH_SHARD_KIND"));
            row.put("shardKey", shards.key());
            row.put("shardCount", shards.partitions().size());
        } else if (bucket != null) {
            row.put("shardKind", LegacyJdbcOperations.name("hashBucketKind", "HASH_BUCKET_KIND"));
            row.put("shardKey", bucket.key());
            row.put("shardCount", bucket.count());
            row.put("shardBucket", bucket.bucket());
        }
        return row;
    }

    private static Map<String, Object> column(TableSchema.Column column, ConversionPlan.Column plan) {
        var row = new LinkedHashMap<String, Object>();
        row.put("source", column.name);
        row.put("sourceType", column.sourceType == null || column.sourceType.isBlank() ? column.type.name() : column.sourceType);
        row.put("target", plan.destination());
        if (plan.refusal() == null) {
            row.put("targetType", plan.type());
            row.put("status", "PLANNED");
        } else {
            row.put("status", "UNAVAILABLE");
            row.put("reason", plan.refusal());
        }
        return row;
    }

    private static Map<String, Object> messageEnvelope() {
        return Map.of("version", new MessageEvent().version, "eventFields", messageFields(MessageEvent.class),
                "changeFields", messageFields(Change.class), "cellFields", messageFields(Cell.class));
    }

    private static List<String> messageFields(Class<?> dto) {
        return Codec.JSON.getSerializationConfig().introspect(Codec.JSON.constructType(dto)).findProperties().stream()
                .filter(BeanPropertyDefinition::couldSerialize).map(BeanPropertyDefinition::getName).sorted().toList();
    }

    private static int bytes(Object value) { return Codec.encode(value).getBytes(StandardCharsets.UTF_8).length; }
}
