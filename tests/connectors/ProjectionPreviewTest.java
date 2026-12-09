package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProjectionPreviewTest {
    @Test void usesNativeWriterTypesAndResolvesOnlySelectedRoutes() {
        var source = table("orders", "purchases");
        var id = column("id", TableSchema.Type.UINT64, "BIGINT UNSIGNED");
        var label = column("Label", TableSchema.Type.STRING, "VARCHAR");
        label.length = 200;
        label.defaultExpression = "private column default";
        source.columns.addAll(List.of(id, label));
        var postgres = target("pg", TargetProduct.fromName("POSTGRESQL"));
        postgres.explicitTablesOnly = true;
        postgres.tableRoutes.add(new TableRouting.Rule("orders", "purchases", "curated", "sales"));
        var oracle = target("oracle", "ORACLE");
        var clickhouse = target("ch", TargetProduct.PROVIDED_ANALYTICAL);
        clickhouse.setProductId("CLICKHOUSE");
        var gbase = target("gb", TargetProduct.PROVIDED_ANALYTICAL);
        gbase.setProductId("GBASE_8A");
        gbase.tableRoutes.add(new TableRouting.Rule("orders", "purchases", "Analytics", "Sales"));
        var gaussdb = target("gauss", TargetProduct.fromName("GAUSSDB"));
        var result = Codec.JSON.valueToTree(ProjectionPreview.inspect(List.of(postgres, oracle, clickhouse, gbase, gaussdb),
                List.of(source, table("orders", "excluded"))));

        var rows = result.path("tables");
        assertEquals(9, rows.size());
        assertEquals("pg", rows.get(0).path("target").asText());
        assertEquals("curated", rows.get(0).path("targetNamespace").asText());
        assertEquals("sales", rows.get(0).path("targetTable").asText());
        var postgresRouting = postgres.routing();
        var writerPlan = TargetConversion.plan(postgres.id, postgres.product, postgres.uniquePolicy, postgresRouting,
                source, postgresRouting.resolve(source), postgres.jdbcPolicy());
        assertEquals(writerPlan.version(), rows.get(0).path("conversionPlanVersion").asInt());
        assertEquals(source.version, rows.get(0).path("sourceSchemaVersion").asInt());
        assertEquals(writerPlan.digest(), rows.get(0).path("conversionPlanSha256").asText());
        assertEquals("DECIMAL(20,0)", rows.get(0).path("columns").get(0).path("targetType").asText());
        assertEquals("VARCHAR(200)", rows.get(0).path("columns").get(1).path("targetType").asText());
        assertEquals("NUMBER(20,0)", rows.get(1).path("columns").get(0).path("targetType").asText());
        assertEquals("Nullable(UInt64)", rows.get(3).path("columns").get(0).path("targetType").asText());
        assertEquals("analytics", rows.get(5).path("targetNamespace").asText());
        assertEquals("sales", rows.get(5).path("targetTable").asText());
        assertEquals("label", rows.get(5).path("columns").get(1).path("target").asText());
        assertEquals("VARCHAR(200)", rows.get(5).path("columns").get(1).path("targetType").asText());
        var gaussColumn = rows.get(7).path("columns").get(0);
        assertEquals("PLANNED", gaussColumn.path("status").asText());
        assertEquals("DECIMAL(20,0)", gaussColumn.path("targetType").asText());
        assertFalse(gaussColumn.has("reason"));
        assertFalse(result.toString().contains("private column default"));
    }

    @Test void carriesActualMessageFieldsAndTheLogicalRowChannel() {
        var table = table("orders", "order.items");
        table.columns.add(column("name", TableSchema.Type.STRING, "TEXT"));
        var result = Codec.JSON.valueToTree(ProjectionPreview.inspect(List.of(target("broker", "KAFKA")),
                List.of(table)));
        var row = result.path("tables").get(0);
        assertEquals("MESSAGE_IMAGES", row.path("kind").asText());
        assertEquals(MessageSink.channel("replica", table), row.path("channel").asText());
        assertEquals("CELL", row.path("columns").get(0).path("targetType").asText());
        var envelope = result.path("messageEnvelope");
        assertEquals(new MessageEvent().version, envelope.path("version").asInt());
        var eventFields = new TreeSet<String>();
        Codec.JSON.valueToTree(new MessageEvent()).fieldNames().forEachRemaining(eventFields::add);
        var previewFields = new TreeSet<String>();
        envelope.path("eventFields").forEach(field -> previewFields.add(field.asText()));
        assertEquals(eventFields, previewFields);
        assertEquals(Codec.JSON.valueToTree(List.of("present", "value")), envelope.path("cellFields"));
    }

    @Test void marksUnsupportedColumnsAndBoundsWideUnicodeMappings() {
        var unsupported = table("orders", "dated");
        unsupported.columns.add(column("happened", TableSchema.Type.DATE, "DATE"));
        var refused = Codec.JSON.valueToTree(ProjectionPreview.inspect(List.of(target("orcl", "ORACLE")),
                List.of(unsupported))).path("tables").get(0).path("columns").get(0);
        assertEquals("ORACLE_SINK_TYPE_REQUIRES_PLAN", refused.path("reason").asText());

        var many = new ArrayList<TableSchema>();
        for (int row = 0; row < 130; row++) {
            var wide = table("orders", "table_" + row);
            for (int column = 0; column < 100; column++)
                wide.columns.add(column("数据".repeat(20) + column, TableSchema.Type.JSON, "jsonb"));
            many.add(wide);
        }
        var result = ProjectionPreview.inspect(List.of(target("pg", TargetProduct.fromName("POSTGRESQL"))), many);
        var preview = Codec.JSON.valueToTree(result);
        assertTrue(preview.path("truncated").asBoolean());
        assertTrue(preview.path("tables").get(0).path("columnsTruncated").asBoolean());
        assertTrue(preview.path("tables").get(0).path("columns").size() <= 64);
        assertTrue(Codec.encode(result).getBytes(StandardCharsets.UTF_8).length <= 24 * 1024);
    }

    private static PipelineConfig.Target target(String id, String product) {
        var target = target(id, TargetProduct.PROVIDED_LEGACY_MESSAGE);
        target.setProductId(product);
        return target;
    }

    private static PipelineConfig.Target target(String id, TargetProduct product) {
        var target = new PipelineConfig.Target();
        target.id = id;
        target.product = product;
        target.mappings = Map.of("orders", "replica");
        return target;
    }

    private static TableSchema table(String database, String table) {
        var schema = new TableSchema();
        schema.database = database;
        schema.name = table;
        schema.id = TableSchema.identity(database, schema.schema, table);
        return schema;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, String sourceType) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = sourceType;
        return column;
    }
}
