package io.github.rivomesh;

import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.platform.ReplicationDirectory;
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
            return check.stage().equals(unsupported) || check.fieldPath().equals(unsupported) ? Optional.empty()
                    : Optional.of(new Claim(Grade.EXACT,"MATCH","",List.of()));
        }
    }

    private Inspector inspector(String rejected) {
        var provider = new Provider(rejected);
        return (task,target,plans) -> {
            assertEquals(1,plans.size());
            return Optional.of(binding(task.sourceProduct(),target.product(),target.id(),provider));
        };
    }

    private Binding binding(String source, String product, String id, Provider provider) {
        return new Binding(new Scope(source,"1","native","single","src","1"),
                new Scope(product,"1","native","single",id,"1"),provider,provider,provider,"1");
    }

    private TableSchema items() {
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
        return table;
    }

    @Test void previewDistinguishesBindingAndRoutingFailuresWithoutExposingProviderErrors() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("MYSQL");
        var table = items();
        var view = new HashMap<String,Object>();
        java.util.function.Function<List<Inspector>,String> reason = inspectors -> {
            PipelineFidelity.preview(config,List.of(table),null,view,inspectors);
            return Codec.JSON.valueToTree(view.get("fidelity")).path("reason").asText();
        };
        var ok = inspector("");
        assertEquals("FIDELITY_INSPECTION_REQUIRED", reason.apply(List.of()));
        assertEquals("FIDELITY_INSPECTION_REQUIRED", reason.apply(List.of((a,b,c) -> Optional.empty())));
        assertEquals("FIDELITY_INSPECTION_AMBIGUOUS", reason.apply(List.of(ok,ok)));
        assertEquals("FIDELITY_INSPECTION_FAILED", reason.apply(List.of((a,b,c) -> {
            throw new IllegalArgumentException("JDBC secret");
        })));
        assertFalse(view.toString().contains("secret"));
        Inspector broken = (a,b,c) -> { throw new UnsupportedOperationException("provider secret"); };
        assertEquals("FIDELITY_INSPECTION_FAILED", assertThrows(IllegalStateException.class,
                () -> reason.apply(List.of(broken))).getMessage());
        var provider = new Provider("");
        var wrong = new Scope("OTHER","1","native","single","src","1");
        assertEquals("FIDELITY_SCOPE_MISMATCH", reason.apply(List.of((a,b,c) ->
                Optional.of(new Binding(wrong,wrong,provider,provider,provider,"1")))));
        config.source.type = "IBM_DB2";
        config.source.captureRouteId = "DB2_READ_LOG_V1";
        assertEquals("FIDELITY_TRANSFER_UNSUPPORTED", reason.apply(List.of(ok)));
        config.source.type = "MYSQL";
        config.source.captureRouteId = "MISSING";
        assertEquals("FIDELITY_ROUTE_REQUIRED", reason.apply(List.of(ok)));
        config.source.captureRouteId = null;
        config.targets.getFirst().mappings.clear();
        assertEquals("FIDELITY_EMPTY_ROUTE", reason.apply(List.of(ok)));
        config.fidelityPlan = new FidelityPlan.Reference(1,"a".repeat(64));
        assertThrows(IllegalStateException.class, () -> reason.apply(List.of()));
    }

    @Test void draftRequirementsAreIndependentOfInspectionAvailabilityAndDoNotChangeLegacyIdentity() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("POSTGRESQL");
        var nativeTarget = new PipelineConfig.Target();
        nativeTarget.setProductId("MYSQL");
        nativeTarget.id = "mirror";
        nativeTarget.mappings.put("orders","native");
        config.targets.add(nativeTarget);
        var before = config.fingerprint();
        var view = new HashMap<String,Object>();
        for (var origin : FidelityPlan.Origin.values()) {
            PipelineFidelity.preview(config,List.of(items()),null,view,List.of(),origin);
            var info = Codec.JSON.valueToTree(view.get("fidelity"));
            assertEquals(origin.name(),info.path("origin").asText());
            assertFalse(info.path("pinned").asBoolean());
            if (origin == FidelityPlan.Origin.CREATE || origin == FidelityPlan.Origin.IMPORT || origin == FidelityPlan.Origin.EDIT_DRAFT) {
                assertEquals("AUTO",info.path("policy").asText());
                assertFalse(info.path("admitted").asBoolean(true));
                assertEquals("STRICT_NATIVE",info.at("/targets/mirror/policy").asText());
                assertEquals("LOSSLESS",info.at("/targets/pg/policy").asText());
            } else {
                assertEquals("LEGACY",info.path("policy").asText());
                assertFalse(info.has("admitted"));
            }
            assertEquals(before,config.fingerprint());
        }
    }

    @Test void aMissingClaimForTheLastColumnOfTheLastTableBlocksTheEntirePlan() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("MYSQL");
        var tables = new ArrayList<TableSchema>();
        for (int i=1; i<=65; i++) {
            var table = items();
            table.name = "items"+i;
            table.id = TableSchema.identity(table.database,"",table.name);
            tables.add(table);
        }
        var last = tables.getLast();
        for (int i=2; i<=65; i++) {
            var column = TableSchema.Column.projected("sku"+i,TableSchema.Type.INT64,false);
            column.sourceType = "bigint";
            last.columns.add(column);
        }
        assertEquals(true,ProjectionPreview.inspect(config,tables).get("truncated"));
        String missing = last.id + "/sku65";
        var provider = new Provider(missing);
        Inspector inspectAll = (task,target,plans) -> {
            assertEquals(65,plans.size());
            assertTrue(plans.stream().anyMatch(plan -> plan.source().tableId().equals(last.id) && plan.columns().size()==65));
            return Optional.of(binding(task.sourceProduct(),target.product(),target.id(),provider));
        };
        var plan = PipelineFidelity.inspect(config,tables,null,List.of(inspectAll));
        assertFalse(plan.admitted());
        assertTrue(plan.assessment("pg").decisions().stream().anyMatch(d ->
                d.check().fieldPath().equals(missing) && d.result().grade()==Grade.UNKNOWN));
        assertThrows(IllegalStateException.class,plan::reference);
    }

    @Test void guardedTruncateNeedsItsOwnEvidenceAndNeverBecomesAnOrdinaryRow() {
        var config = new PipelineConfigTest().config();
        config.source.type = "POSTGRESQL";
        var target = config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        var tables = List.of(items());
        var denied = PipelineFidelity.inspect(config,tables,null,List.of(inspector("GUARDED_CHANGE")));
        assertFalse(denied.admitted());
        var checks = denied.assessment(target.id).decisions().stream()
                .filter(d -> d.check().stage().equals("GUARDED_CHANGE")).toList();
        assertEquals(1,checks.size());
        assertEquals("TRUNCATE",checks.getFirst().check().dimension());
        assertEquals(Grade.UNKNOWN,checks.getFirst().result().grade());
        assertTrue(PipelineFidelity.inspect(config,tables,null,List.of(inspector(""))).admitted());
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertTrue(PipelineFidelity.inspect(config,tables,null,List.of(inspector("GUARDED_CHANGE"))).admitted());
    }

    private record Reader(String captureRouteId) implements ReplicationProfile.BoundCapture {
        public void validateCheckpoint(io.github.rivomesh.api.SourcePosition position) { fail("unexpected checkpoint"); }
    }

    @Test void snapshotChecksUseReaderIdentityAndExcludeLogOnlyRoutes() {
        var config = new PipelineConfigTest().config();
        config.source.type = "IBM_DB2";
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertEquals("TRANSACTIONAL_OUTBOX",ReplicationDirectory.inspectionSource(config,null).orElseThrow().routeId());
        assertTrue(ReplicationDirectory.inspectionSource(config,new Reader("DB2_READ_LOG_V1")).isEmpty());
        config.source.type = "MARIADB";
        assertTrue(ReplicationDirectory.inspectionSource(config,null).isEmpty());
        var reader = new Reader("TRANSACTION_LOG");
        assertEquals("TRANSACTION_LOG",ReplicationDirectory.inspectionSource(config,reader).orElseThrow().routeId());
        config.targets.getFirst().syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        config.source.captureRouteId = "TRANSACTIONAL_OUTBOX";
        assertTrue(ReplicationDirectory.inspectionSource(config,reader).isEmpty());
    }

    @Test void previewCountsAllRisksBeyondDisplayWindow() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("MYSQL");
        var table = items();
        for (int i = 0; i < 4; i++) {
            var column = TableSchema.Column.projected("extra"+i,TableSchema.Type.INT64,false);
            column.sourceType = "bigint";
            table.columns.add(column);
        }
        var view = new HashMap<String,Object>();
        PipelineFidelity.preview(config,List.of(table),null,view,List.of(inspector("DECODE")));
        var target = Codec.JSON.valueToTree(view.get("fidelity")).path("targets").path("pg");
        assertEquals(16, target.path("risks").size());
        assertEquals(25, target.path("riskCount").asInt());
        assertEquals(9, target.path("omittedRiskCount").asInt());
    }

    @Test void replanFromWriterConversionRejectsDriftAndMissingDecoder() {
        var config = new PipelineConfigTest().config();
        config.targets.getFirst().setProductId("MYSQL");
        var table = items();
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
