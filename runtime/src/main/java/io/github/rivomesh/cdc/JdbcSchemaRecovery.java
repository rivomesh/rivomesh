package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryBudget;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Binds schema recovery to the target and journal product profiles. */
final class JdbcSchemaRecovery {
    private JdbcSchemaRecovery() {}

    static JdbcTargetSchemaChanges targetChanges(PipelineConfig.Target target) {
        return schemaChanges(JdbcTargets.dialect(target));
    }

    private static JdbcTargetSchemaChanges schemaChanges(JdbcTargetDialect dialect) {
        var changes = dialect == null ? null : dialect.schemaChanges();
        if (changes == null) throw new UnsupportedOperationException("JDBC_TARGET_SCHEMA_RECOVERY_UNSUPPORTED");
        return changes;
    }

    static Connection openTarget(PipelineConfig.Target target, RecoveryBudget budget) throws SQLException {
        var profile = targetChanges(target).recoveryConnection(budget);
        return JdbcConnections.open(profile.driver(), target.url, target.username, target.password, profile.properties());
    }

    static boolean receiptExists(Connection connection, JdbcJournal journal, String table)
            throws SQLException {
        return journal.schemaRecovery().recoveryReceiptExists(connection,
                journal.settings.namespace, journal.objectName(table));
    }
    record TargetCut(String relation, String nativeCutSha256,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                              IndexPolicy.Decision index,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                              IndexPolicy.Decision renamedIndex) {}

    static void requireDrained(Connection c, JdbcJournal journal, List<PipelineConfig.Target> targets,
                                       long sequence, Map<String,Object> state,String prefix)throws Exception {
        requireDrained(c,journal,targets,sequence,state,prefix,null);
    }

    static void requireDrained(Connection c, JdbcJournal journal, List<PipelineConfig.Target> targets,
                               long sequence, Map<String,Object> state, String prefix,
                               java.util.function.BiPredicate<String,Map<String,Object>> baseline) throws Exception {
        if (sequence != (long)state.get("normalized")) throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
        Object all = journal.deliveryProgress(c).get("subscriptions");
        if (!(all instanceof Map<?, ?> subscriptions) || subscriptions.size()!=targets.size())
            throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
        for (var target : targets) {
            Journal.Subscription subscription = journal.subscription(c, target.id, true);
            if (subscription.acknowledged != sequence || !"RUNNING".equals(subscription.state)
                    || !(subscriptions.get(target.id) instanceof Map<?, ?> progress)
                    || !Long.toString(sequence).equals(progress.get("safeCoveredSequence"))
                    || progress.get("firstSkippedSequence") != null)
                throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
            if (progress.get("firstSourceExclusionAfterSequence") != null
                    && (baseline == null || !JdbcSourceExclusion.onlyBaseline(journal,c,target.id,baseline)))
                throw new IllegalStateException(prefix+"_SOURCE_EXCLUSION");
        }
        if (JdbcJournal.hasTargetGaps((int)state.get("format"))) JdbcSkipJournal.requireNoPending(journal,c,null);
    }

    static void requireSnapshotAcknowledged(Connection c, JdbcJournal journal,String target,
                                                     Journal.SnapshotState snapshot,String prefix)throws Exception {
        try (var query = c.prepareStatement("SELECT snapshot_id FROM " + journal.table("snapshot_ack")
                + " WHERE pipeline_id=? AND snapshot_scope='source' AND table_id=? AND subscription_id=?")) {
            query.setString(1,journal.settings.pipelineId);query.setString(2,snapshot.tableId);query.setString(3,target);
            try (var rows=query.executeQuery()) {
                if (!rows.next() || !snapshot.snapshotId.equals(rows.getString(1)))
                    throw new IllegalStateException(prefix+"_SNAPSHOT_INCOMPLETE");
            }
        }
    }

}
