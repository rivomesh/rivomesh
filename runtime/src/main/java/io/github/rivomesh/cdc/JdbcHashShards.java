package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.api.JdbcHashReshape;
import io.github.rivomesh.api.JdbcHashPartitions;
import io.github.rivomesh.api.JdbcHashPartitions.Layout;
import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcHashPartitions.Shards;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcTargetDialect;

import java.sql.Connection;
import java.sql.SQLException;

import io.github.rivomesh.cdc.TableRouting.Destination;
import io.github.rivomesh.cdc.TableRouting.HashShards;

/** Binds the task routing model and current receipt namespace to the native partition store. */
final class JdbcHashShards {
    private final ReceiptScope receipts;
    private final JdbcHashPartitions store;

    JdbcHashShards(JdbcSink.Settings settings) {
        receipts = new ReceiptScope(settings.pipelineId, settings.id,
                new Relation(settings.metadataSchema, JdbcSink.metadataName(settings, "shard_layout")));
        store = nativePartitions(settings.productId());
    }

    static boolean exists(String productId, Connection connection, Destination table) throws SQLException {
        return nativePartitions(productId).exists(connection, relation(table));
    }

    void create(Connection connection, Destination parent, HashShards shards, String definition) throws SQLException {
        store.create(connection, receipts, relation(parent), layout(shards), definition);
    }

    Layout observe(Connection connection, Destination parent, HashShards shards) throws SQLException {
        return store.observe(connection, relation(parent), layout(shards));
    }

    void register(Connection connection, String tableId, Destination parent, HashShards shards) throws SQLException {
        store.register(connection, receipts, tableId, relation(parent), layout(shards));
    }

    void verify(Connection connection, String tableId, Destination parent, HashShards shards) throws SQLException {
        verifiedLayout(connection, tableId, parent, shards);
    }

    Layout verifiedLayout(Connection connection, String tableId, Destination parent, HashShards shards) throws SQLException {
        return store.verifiedLayout(connection, receipts, tableId, relation(parent), layout(shards));
    }

    void relocateReceipt(Connection connection, String tableId, Destination parent, HashShards shards, Layout before)
            throws SQLException {
        store.relocateReceipt(connection, receipts, tableId, relation(parent), layout(shards), before);
    }

    void updateLayoutReceipt(Connection connection, String tableId, Layout before, Layout after) throws SQLException {
        store.updateLayoutReceipt(connection, receipts, tableId, before, after);
    }

    static ReceiptScope receiptScope(String pipeline, PipelineConfig.Target target) {
        return new ReceiptScope(pipeline, target.id, receiptTable(target));
    }

    static Relation receiptTable(PipelineConfig.Target target) {
        return JdbcTargets.receiptRelation(target, "shard_layout");
    }

    static JdbcHashReshape.Ownership ownership(JdbcTargetDialect dialect) {
        return new JdbcHashReshape.Ownership() {
            @Override public String legacyTable() { return JdbcOwnershipLayout.LEGACY_TABLE; }

            @Override public String table() { return dialect.ownershipTable(); }

            @Override public void initialize(Connection connection, String schema) throws SQLException {
                dialect.ensureOwnership(connection, schema);
            }

            @Override public void claim(Connection connection, Relation leaf, JdbcHashReshape.Cut cut) throws SQLException {
                TargetOwnership.claim(connection, leaf.schema(), leaf.name(), cut.pipeline(), cut.target(), cut.generation(), table());
            }

            @Override public void lockAndVerify(Connection connection, Relation leaf, JdbcHashReshape.Cut cut) throws SQLException {
                TargetOwnership.lockAndVerify(connection, leaf.schema(), leaf.name(), cut.pipeline(), cut.target(), cut.generation(), table());
            }
        };
    }

    static Relation relation(Destination table) { return new Relation(table.namespace(), table.table()); }

    static Shards layout(HashShards shards) {
        return new Shards(shards.key(), shards.partitions().stream().map(JdbcHashShards::relation).toList());
    }

    private static JdbcHashPartitions nativePartitions(String productId) {
        return JdbcTargets.requireMaintenance(productId).hashPartitions();
    }
}
