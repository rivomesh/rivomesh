package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableRouting;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class LegacyRoutingTest {
    private static TableRouting routes(TableRouting.Rule... rules) {
        return new TableRouting(Map.of("sales", "public"), List.of(rules), false,
                TargetProduct.PROVIDED_JDBC, "receipts", "POSTGRESQL");
    }

    private static TableSchema table() {
        var table = new TableSchema();
        table.database = "sales";
        table.name = "orders";
        table.primaryKey = List.of("id");
        table.columns.add(TableSchema.Column.projected("id", TableSchema.Type.INT64, false));
        return table;
    }

    @Test void disabledAndRenamedTablesRetainTheirWireContract() {
        var table = table();
        assertFalse(routes().configured());
        assertEquals(new TableRouting.Destination("public", "orders"), routes().resolve(table));
        String wire = """
                {"sourceDatabase":"sales","sourceTable":"orders","targetNamespace":"archive","targetTable":"history"}""";
        var rename = Codec.decode(wire, TableRouting.Rule.class);
        assertEquals(wire, Codec.encode(rename));
        assertEquals(new TableRouting.Destination("archive", "history"), routes(rename).resolve(table));
        var duplicate = new TableRouting.Rule("sales", "items", "archive", "HISTORY");
        assertEquals("TABLE_ROUTE_COLLISION", assertThrows(IllegalArgumentException.class,
                () -> routes(rename, duplicate)).getMessage());
    }

    @Test void nativePartitionsAndCrossDatabaseBucketsRemainDistinct() {
        var table = table();
        var nativeRoute = routes(new TableRouting.Rule("sales", "orders", "public", "orders", "id", 3, null, null));
        nativeRoute.verify(List.of(table));
        assertNull(nativeRoute.bucket(table));
        assertEquals("orders_p2", nativeRoute.shards(table).partitions().get(2).table());
        var crossDb = routes(new TableRouting.Rule("sales", "orders", "public", "orders", "id", 3, null, 2));
        crossDb.verify(List.of(table));
        assertNull(crossDb.shards(table));
        var bucket = crossDb.bucket(table);
        assertTrue(bucket.includes(table, List.of(Cell.value("-1"))));
        assertFalse(bucket.includes(table, List.of(Cell.value("1"))));
        assertFalse(bucket.includes(table, null));
        assertEquals("SHARD_BUCKET_KEY_MISSING", assertThrows(IllegalArgumentException.class,
                () -> bucket.includes(table, List.of(Cell.missing()))).getMessage());
    }
}
