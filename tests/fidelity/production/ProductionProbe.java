package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.FidelityPlan;
import io.github.rivomesh.cdc.IndexPolicy;
import io.github.rivomesh.cdc.ProjectionPreview;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.platform.AdapterCatalog;
import io.github.rivomesh.platform.ReplicationDirectory;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Runs outside the test classpath. No JDBC connection, task registration or provider stubs. */
public final class ProductionProbe {
    public static void main(String[] args) throws Exception {
        var roles = AdapterCatalog.entries();
        var rows = new ArrayList<Object>();
        var matrix = new TreeMap<String,Object>();
        for (var entry : roles) {
            var id = entry.get("id");
            var role = Role.valueOf(entry.get("role"));
            rows.add(Map.of("id", id, "role", role, "status", entry.get("status"),
                    "profiles", role == Role.JOURNAL ? List.of() : ReplicationDirectory.profiles(id,role)));
            if (role != Role.SOURCE) continue;
            for (var target : roles) {
                if (!"SINK".equals(target.get("role"))) continue;
                var sink = target.get("id");
                matrix.put(id + "/" + sink, Map.of(
                        "snapshot", check(id,sink,true,false),
                        "changes", check(id,sink,false,true),
                        "combined", check(id,sink,true,true)));
            }
        }
        var plans = new TreeMap<String,Object>();
        for (var product : List.of("MYSQL","POSTGRESQL","GAUSSDB")) plans.put(product, plan(product));
        var inspectors = new java.util.TreeSet<String>();
        for (var product : plans.keySet()) {
            var sample = request(product);
            TargetPreflightReviews.inspectors(sample).forEach(i -> inspectors.add(i.getClass().getName()));
        }
        var providers = ServiceLoader.load(FidelityProvider.class).stream().map(p -> p.type().getName()).sorted().toList();
        System.out.println(Codec.JSON.writeValueAsString(Map.of("rows", rows, "matrix", matrix,
                "inspectors", inspectors, "providers", providers, "syntheticPlans", plans)));
    }

    private static String check(String source, String sink, boolean snapshot, boolean changes) {
        try {
            ReplicationDirectory.validateTransfer(source,sink,snapshot,changes);
            return "NO_STATIC_REJECTION";
        } catch (IllegalArgumentException ex) {
            return ex.getMessage();
        }
    }

    private static PipelineConfig request(String product) {
        var config = new PipelineConfig();
        config.source.type = product;
        config.databases = List.of("sales");
        var target = new PipelineConfig.Target();
        target.id = "out";
        target.setProductId(product);
        target.mappings.put("sales","ods");
        config.targets.add(target);
        return config;
    }

    private static Map<String,Object> plan(String product) {
        var config = request(product);
        var target = config.targets.getFirst();
        var table = catalog(product);
        var result = new TreeMap<String,Object>();
        PipelineFidelity.preview(config,List.of(table),null,result);
        var draft = new TreeMap<String,Object>();
        PipelineFidelity.preview(config,List.of(table),null,draft,TargetPreflightReviews.inspectors(config),FidelityPlan.Origin.CREATE);
        result.put("newTask",draft.get("fidelity"));
        var routing = target.routing();
        var destination = routing.resolve(table);
        result.put("defaultColumn", ProjectionPreview.conversion(target,table,routing,destination,product).columns().getLast());
        result.put("index", IndexPolicy.plan(table,target.product,target.uniquePolicy));
        if (!product.equals("GAUSSDB")) {
            target.nativeTypeProfile = product.toLowerCase(Locale.ROOT) + "-scalar-v2";
            result.put("explicitProfileColumn", ProjectionPreview.conversion(target,table,routing,destination,product).columns().getLast());
            target.nativeTypeProfile = null;
        }
        var source = ReplicationDirectory.profiles(product,Role.SOURCE).getFirst();
        var sink = ReplicationDirectory.profiles(product,Role.SINK).getFirst();
        result.put("fullOpTransfer",source.supportsTransferTo(sink,true,source.operations()));
        var transfer = ReplicationDirectory.rowTransfer(source,target).orElseThrow();
        result.put("rowOperations",transfer.rows().stream().sorted().toList());
        result.put("guardedOperations",transfer.guarded().stream().sorted().toList());
        config.fidelityPlan = new FidelityPlan.Reference(1,"a".repeat(64));
        try {
            PipelineFidelity.preview(config,List.of(table),null,new TreeMap<>());
            result.put("pinned","ACCEPTED");
        } catch (IllegalStateException ex) {
            result.put("pinned",ex.getMessage());
        }
        return result;
    }

    private static TableSchema catalog(String product) {
        var table = new TableSchema();
        table.database = "sales";
        table.schema = "";
        table.name = "items";
        table.id = TableSchema.identity(table.database,table.schema,table.name);
        table.sourceEngine = product.equals("MYSQL") ? "InnoDB" : product;
        table.primaryKey.add("id");
        for (var name : List.of("id","sku")) {
            var column = TableSchema.Column.projected(name,TableSchema.Type.INT64,false);
            column.precision = 10;
            column.sourceType = switch (product) {
                case "MYSQL" -> {
                    table.properties.put("mysql.type." + name,"int");
                    yield "int";
                }
                case "POSTGRESQL" -> {
                    table.properties.put("pg.oid." + name,"23");
                    table.properties.put("pg.modifier." + name,"-1");
                    yield "23";
                }
                default -> "integer";
            };
            table.columns.add(column);
        }
        var index = new TableSchema.Index();
        index.name = "uk_sku";
        index.columns.add("sku");
        index.unique = true;
        index.method = "BTREE";
        table.indexes.add(index);
        return table;
    }
}
