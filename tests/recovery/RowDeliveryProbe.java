package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.SourcePosition;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

/** A rejected event after an insert must never reach a publisher or advance a checkpoint. */
public final class RowDeliveryProbe {
    static SourceTransaction mixed(Change.Operation operation) {
        var tx = new SourceTransaction();
        tx.id = "tx";
        tx.streamGeneration = "generation";
        tx.position = new SourcePosition(1,"POSTGRESQL","fixture",Map.of());
        var insert = new Change();
        insert.eventId = "1";
        insert.operation = Change.Operation.INSERT;
        insert.tableId = "sales.orders";
        insert.after = List.of();
        var tail = new Change();
        tail.operation = operation;
        tail.eventId = "2";
        tail.tableId = insert.tableId;
        if (operation == Change.Operation.TRUNCATE)
            tail.attributes.put(Change.POSTGRESQL_TRUNCATE_APPROVAL,"a".repeat(64));
        tx.changes.addAll(List.of(insert,tail));
        tx.validate();
        return tx;
    }

    static void reject(SinkAdapter sink, Change.Operation operation, String reason) throws Exception {
        try {
            sink.apply(1,1,mixed(operation));
            throw new AssertionError(operation);
        } catch (IllegalStateException expected) {
            if (!reason.equals(expected.getMessage())) throw expected;
        }
    }

    public static void main(String[] args) throws Exception {
        RowDelivery.validate(mixed(Change.Operation.BARRIER),false);
        RowDelivery.validate(mixed(Change.Operation.TRUNCATE),true);
        var settings = new JdbcSink.Settings();
        settings.driver = "org.h2.Driver";
        settings.product = TargetProduct.fromName("H2");
        settings.pipelineId = "pipeline";
        settings.id = "sink";
        settings.generation = "generation";
        settings.fingerprint = Codec.sha256("fixture");
        settings.databases.put("sales","mirror");
        settings.url = "jdbc:h2:mem:row_delivery;DB_CLOSE_DELAY=-1";
        try (var jdbc = new JdbcSink(settings)) {
            long sequence = jdbc.activate(1).sequence;
            reject(jdbc, Change.Operation.TRUNCATE, "TRUNCATE_PLAN_REQUIRED");
            reject(jdbc, Change.Operation.DDL, "DDL_PLAN_REQUIRED");
            if (jdbc.checkpoint().sequence != sequence) throw new AssertionError("checkpoint advanced");
        }
        var store = (PublicationStore) Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                new Class<?>[]{PublicationStore.class},(proxy,method,params)-> {
                    if (method.getName().equals("generation")) return "generation";
                    throw new AssertionError("publication store touched: "+method.getName());
                });
        var config = new AnalyticalTargetProvider.Settings(null,"pipeline","sink","generation","fixture",
                "meta",Map.of("sales","mirror"),null,null,Map.of());
        try (var analytical = MessageSink.analytical("STARROCKS",config,store,1024,true)) {
            reject(analytical, Change.Operation.TRUNCATE, "TRUNCATE_PLAN_REQUIRED");
            reject(analytical, Change.Operation.DDL, "DDL_PLAN_REQUIRED");
        }
        System.out.println("PASS mixed row commits rejected before analytical publication and JDBC checkpoint");
    }
}
