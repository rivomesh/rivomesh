package io.github.rivomesh;

import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.cdc.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class PipelineFidelityTest {
    @Test void hanaOutboxRequiresOpenedTenantIdentityAndInitialSnapshot() throws Exception {
        var task = new PipelineConfigTest().config();
        task.databases = List.of("SALES");
        task.sourceTables.put("SALES", List.of("ORDERS"));
        task.source.type = "SAP_HANA";
        task.source.topology = "SINGLE";
        task.source.database = "HXE";
        task.source.captureRouteId = "TRANSACTIONAL_OUTBOX";
        task.source.jdbc = new Config.JdbcSource();
        task.source.jdbc.url = "jdbc:sap://source:39041";
        var dst = task.targets.getFirst();
        dst.setProductId("SAP_HANA");
        dst.url = "jdbc:sap://target:39044";
        dst.metadataSchema = "RECEIPTS";
        dst.mappings.clear();
        dst.mappings.put("SALES", "MIRROR");
        assertDoesNotThrow(task::validate);
        assertTrue(DatabaseSources.requiresOpenedJdbcIdentity(task.source.type));
        assertFalse(JdbcTargets.require(dst.productId()).provider().provesSeparateSource(null,task.source.type));
        dst.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        assertThrows(IllegalArgumentException.class,task::validate);
    }

    @Test void analyticalFeedRequiresDisjointNamespacesAndSameProduct() {
        checkFeed("GBASE_8A", "jdbc:gbase://source:5258/orders?vcName=vc1", "jdbc:gbase://target:5258/app?vcName=vc1");
        checkFeed("HIVE", "jdbc:hive2://source:10000/default", "jdbc:hive2://target:10000/default");
        checkFeed("DORIS", "jdbc:mysql://source:9030/orders", "jdbc:mysql://target:9030/");
        checkFeed("CLICKHOUSE", "http://127.0.0.1:8124", "http://127.0.0.1:8123");
        checkFeed("STARROCKS", "jdbc:mysql://127.0.0.1:9030/orders", "jdbc:mysql://127.0.0.1:9030/");
    }

    private void checkFeed(String product, String sourceUrl, String targetUrl) {
        var task = new PipelineConfigTest().config();
        task.databases = List.of("orders");
        task.sourceTables.put("orders", List.of("items"));
        task.source.type = product;
        task.source.topology = "SINGLE";
        task.source.jdbc = new Config.JdbcSource();
        task.source.jdbc.url = sourceUrl;
        var dst = task.targets.getFirst();
        dst.setProductId(product);
        dst.password = "fixture";
        dst.url = targetUrl;
        if ("DORIS".equals(product))
            dst.setLegacyAnalyticalGroup("doris", Codec.JSON.createObjectNode().put("loadUrl","http://target:8040"));
        if ("HIVE".equals(product))
            dst.setLegacyAnalyticalGroup("hive", Codec.JSON.createObjectNode().put("acknowledgeIndexOmission",true));
        dst.mappings.clear();
        dst.mappings.put("orders", "mirror");
        assertEquals("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        task.source.captureRouteId = "APPEND_FEED";
        assertDoesNotThrow(task::validate);
        dst.mappings.put("orders", "orders");
        assertEquals("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        dst.mappings.put("orders", "mirror");
        dst.setProductId("DORIS".equals(product) ? "CLICKHOUSE" : "DORIS");
        assertEquals("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void coordinatorOutboxRequiresExplicitSameProductAndSnapshot() {
        for (String product : List.of("GREENPLUM", "CLOUDBERRY")) {
            var task = new PipelineConfigTest().config();
            task.databases = List.of("orders");
            task.sourceTables.put("orders", List.of("items"));
            task.source.type = product;
            task.source.topology = "SINGLE";
            task.source.database = "origin";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = "jdbc:postgresql://source/origin";
            var dst = task.targets.getFirst();
            dst.setProductId(product);
            dst.mappings.clear();
            dst.mappings.put("orders", "mirror");
            assertEquals("MPP_TARGET_PROFILE_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class, task::validate).getMessage());
            task.source.captureRouteId = "TRANSACTIONAL_OUTBOX";
            assertDoesNotThrow(task::validate);
            dst.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            assertThrows(IllegalArgumentException.class, task::validate);
            dst.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            dst.setProductId(product.equals("GREENPLUM") ? "CLOUDBERRY" : "GREENPLUM");
            assertEquals("MPP_TARGET_PROFILE_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        }
    }

    @Test void gbase8sSameProductPreservesSingleLoggedDatabaseConstraint() {
        var task = new PipelineConfigTest().config();
        task.databases = List.of("gbasedbt");
        task.sourceTables.put("gbasedbt", List.of("orders"));
        var dst = task.targets.getFirst();
        dst.setProductId("GBASE_8S");
        dst.url = "jdbc:gbasedbt-sqli://target:9088/mirror:GBASEDBTSERVER=gbase01";
        dst.metadataSchema = "mirror";
        dst.mappings.clear();
        dst.mappings.put("gbasedbt", "mirror");
        assertDoesNotThrow(task::validate); // existing MySQL route
        task.source.type = "GBASE_8S";
        task.source.topology = "SINGLE";
        task.source.database = "fixture";
        task.source.jdbc = new Config.JdbcSource();
        task.source.jdbc.url = "jdbc:gbasedbt-sqli://source:9088/fixture:GBASEDBTSERVER=gbase01";
        task.source.captureRouteId = "TRANSACTIONAL_OUTBOX";
        assertDoesNotThrow(task::validate);
        dst.mappings.put("gbasedbt", "other");
        assertEquals("GBASE8S_ONE_LOGGED_DATABASE_REQUIRED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void gbase8sTargetChecksTableEngineAndReceiptNames() {
        var target = Gbase8sProfile.INSTANCE;
        var table = new TableSchema();
        table.name = "orders";
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        table.columns.add(id);
        table.primaryKey.add(id.name);
        for (String engine : List.of("InnoDB", "GBASE_8S")) {
            table.sourceEngine = engine;
            assertDoesNotThrow(() -> target.validateTable(table, List.of()));
        }
        for (String name : List.of("rm_sink_job", "RM3_SINK_TABLE")) {
            table.name = name;
            assertThrows(IllegalArgumentException.class, () -> target.validateTable(table, List.of()));
        }
        table.name = "orders";
        table.sourceEngine = "UNKNOWN";
        assertThrows(IllegalArgumentException.class, () -> target.validateTable(table, List.of()));
    }

    private record Provider(String unsupported) implements FidelityProvider {
        public Optional<Description> describe(Scope scope) {
            return Optional.of(new Description(1,scope,new Descriptor("relation","items","table","row",
                    Map.of(),List.of(),"utf8")));
        }
        public Optional<Claim> compare(Check check, Description source, Description target) {
            return check.stage().equals(unsupported) ? Optional.empty()
                    : Optional.of(new Claim(Grade.EXACT,"MATCH","",List.of()));
        }
    }

    private Inspector inspector(String rejected) {
        var provider = new Provider(rejected);
        return (task,target,plans) -> {
            assertEquals(1,plans.size());
            return Optional.of(new Binding(new Scope(task.sourceProduct(),"1","native","single","src","1"),
                    new Scope(target.product(),"1","native","single",target.id(),"1"),provider,provider,provider,"1"));
        };
    }

    @Test void replanFromWriterConversionRejectsDriftAndMissingDecoder() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("MYSQL");
        var table = new TableSchema();
        table.database="orders";
        table.name="items";
        table.id=TableSchema.identity("orders","","items");
        var column = new TableSchema.Column();
        column.name="id";
        column.sourceType="bigint";
        column.type=TableSchema.Type.INT64;
        table.columns.add(column);
        table.primaryKey.add("id");
        var tables = List.of(table);
        var ok = List.of(inspector(""));
        var plan = PipelineFidelity.inspect(config,tables,null,ok);
        var reference = plan.reference();
        assertEquals(FidelityPlan.Policy.STRICT_NATIVE, plan.policy("pg"));
        var denied = PipelineFidelity.inspect(config,tables,null,List.of(inspector("DECODE")));
        assertFalse(denied.admitted());
        assertThrows(IllegalStateException.class, () -> reference.verify(denied));
        var preview = new HashMap<String,Object>();
        var prior = config.fingerprint();
        PipelineFidelity.preview(config,tables,null,preview,ok);
        assertEquals(prior,config.fingerprint());
        var data = Codec.JSON.valueToTree(preview.get("fidelity"));
        assertEquals(reference.digest(), data.path("digest").asText());
        assertEquals("LEGACY", data.path("policy").asText());
        config.fidelityPlan = new FidelityPlan.Reference(1,"a".repeat(64));
        assertThrows(IllegalStateException.class, () -> PipelineFidelity.preview(config,tables,null,preview,ok));
        config.fidelityPlan = reference;
        PipelineFidelity.preview(config,tables,null,preview,ok);
        assertEquals(reference.digest(), Codec.JSON.valueToTree(preview.get("fidelity")).path("digest").asText());
        table.version++;
        assertThrows(IllegalStateException.class, () -> reference.verify(PipelineFidelity.inspect(config,tables,null,ok)));
    }
}
