package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcAdoptedUnique;

import java.sql.Connection;

/** Host index plan and adoption receipt passed to the installed target maintenance provider. */
final class AdoptedUnique {
    private AdoptedUnique() {}

    static JdbcAdoptedUnique.Proposal candidate(TableSchema table, JdbcSink.Settings settings) {
        var planned = IndexPolicy.plan(table, settings.product, settings.uniquePolicy).stream()
                .map(index -> new JdbcAdoptedUnique.PlannedIndex(index.action,
                        new JdbcAdoptedUnique.Proposal(index.sourceName, index.targetName,
                                JdbcSink.constraintName(index), index.columns)))
                .toList();
        return provider(settings).candidate(table, planned);
    }

    static JdbcAdoptedUnique.Receipt verifyExisting(Connection connection, JdbcSink.Settings settings, String schema,
                                                  TableSchema table, TargetBaselineAdoption.Receipt adoption)
            throws Exception {
        return provider(settings).verifyExisting(connection, target(settings, schema), table, adoption(adoption),
                () -> candidate(table, settings));
    }

    static String runtimeConstraint(Connection connection, JdbcSink.Settings settings, String schema, TableSchema table)
            throws Exception {
        var provider = provider(settings);
        if (!provider.openRestoreReceipt(connection, target(settings, schema))) return null;
        var adoption = TargetBaselineAdoption.findReceipt(connection, settings);
        if (adoption == null || !settings.generation.equals(adoption.generation())
                || !settings.fingerprint.equals(adoption.fingerprint()))
            throw new IllegalStateException("ADOPTED_UNIQUE_RECEIPT_CHANGED");
        var receipt = verifyExisting(connection, settings, schema, table, adoption);
        return receipt == null ? null : receipt.proposal().constraint();
    }

    static JdbcAdoptedUnique.Outcome install(Connection connection, JdbcSink.Settings settings, String schema,
                                            TargetBaselineAdoption.Replay baseline, JdbcAdoptedUnique.Approval approval,
                                            JdbcAdoptedUnique.Check verify) throws Exception {
        var table = baseline.table();
        return provider(settings).install(connection, target(settings, schema), table, adoption(baseline.receipt()),
                candidate(table, settings), baseline.restoredUnique(), approval, verify);
    }

    private static JdbcAdoptedUnique.Target target(JdbcSink.Settings settings, String schema) {
        return new JdbcAdoptedUnique.Target(settings.metadataSchema, settings.pipelineId, settings.id, schema);
    }

    private static JdbcAdoptedUnique.Adoption adoption(TargetBaselineAdoption.Receipt receipt) {
        return receipt == null ? null : new JdbcAdoptedUnique.Adoption(Codec.sha256(Codec.encode(receipt)),
                receipt.generation());
    }

    private static JdbcAdoptedUnique provider(JdbcSink.Settings settings) {
        return JdbcTargets.requireMaintenance(settings.product.wireId()).adoptedUnique();
    }
}
