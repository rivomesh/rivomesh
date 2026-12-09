package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Journal;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Product-owned receipt layout changes under the host's existing journal fences. */
public interface JdbcTargetObjectMigration {
    record MemberKey(String pipelineId, String targetId) {}
    Comparator<MemberKey> ORDER = Comparator.comparing(MemberKey::pipelineId).thenComparing(MemberKey::targetId);

    @FunctionalInterface
    interface Connect { Connection open() throws SQLException; }

    record Member(MemberKey key, String fingerprint, String metadata, Set<String> destinations, Connect connect) {
        public Member { destinations = Set.copyOf(destinations); }
    }

    record Cut(MemberKey key, Map<String, Object> task, Journal.Subscription subscriber) {}

    interface Fences {
        Map<MemberKey, Cut> lock(String errorPrefix, long fenceMillis) throws Exception;
        void verify(long remainingMillis);

        default void verify() { verify(0); }
    }

    record Result(String target, String generation, long acknowledged, String prefix, int objects,
                  String checkpointSha256, int affectedSubscriptions) {}

    /** Built-in layout profiles can register without replacing the product's connection adapter. */
    default Set<String> products() { return Set.of(); }

    default String receiptTableName(String role) { return null; }

    void requireCurrentLayout(Connection connection, String metadata, Iterable<String> destinations) throws SQLException;
    void requireCurrentOwnership(Connection connection, String schema) throws SQLException;

    Result migrate(Member primary, List<Member> peers, String receipt, Fences fences) throws Exception;
}
