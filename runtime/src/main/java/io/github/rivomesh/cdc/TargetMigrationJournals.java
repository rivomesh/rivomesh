package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Holds one journal row lock per participating task through an offline target migration. */
public final class TargetMigrationJournals implements AutoCloseable {
    public record Subscription(PipelineConfig config, String targetId) {}

    record MemberKey(String pipelineId, String targetId) {}

    static final class Member {
        final PipelineConfig config;
        final PipelineConfig.Target target;

        Member(PipelineConfig config, PipelineConfig.Target target) {
            this.config = config;
            this.target = target;
        }

        MemberKey key() { return new MemberKey(config.pipelineId, target.id); }
        String fingerprint() { return config.fingerprint(); }
    }

    record Cut(MemberKey key, Map<String,Object> task, Journal.Subscription subscriber) {}

    record LockedCut(Cut cut, JdbcJournal journal, Connection connection) {}

    static final Comparator<MemberKey> ORDER = Comparator.comparing(MemberKey::pipelineId)
            .thenComparing(MemberKey::targetId);

    static Member member(Subscription subscription, TargetProduct product, String unsupported) {
        return member(subscription, target -> target.product == product, unsupported);
    }

    static Member member(Subscription subscription, String product, String unsupported) {
        return member(subscription, target -> product.equals(target.productId()), unsupported);
    }

    private static Member member(Subscription subscription, Predicate<PipelineConfig.Target> matches,
                                 String unsupported) {
        var config = subscription.config;
        var target = config.targets.stream().filter(item -> item.id.equals(subscription.targetId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("SINK_ID_INVALID"));
        if (!matches.test(target)) throw new IllegalArgumentException(unsupported);
        return new Member(config, target);
    }

    Map<MemberKey,Cut> lockCuts(Map<MemberKey,Member> members, String errorPrefix) throws Exception {
        return lockCuts(members, errorPrefix, 30000);
    }

    Map<MemberKey,Cut> lockCuts(Map<MemberKey,Member> members, String errorPrefix, long fenceMillis) throws Exception {
        var cuts = new TreeMap<MemberKey,Cut>(ORDER);
        lockJournalCuts(members, errorPrefix, fenceMillis, false).forEach((key, value) -> cuts.put(key, value.cut()));
        return cuts;
    }

    LockedCut lockDataLayoutCut(Member member, String errorPrefix, boolean allowMaintenance) throws Exception {
        return lockJournalCuts(Map.of(member.key(), member), errorPrefix, 30000, allowMaintenance).get(member.key());
    }

    LockedCut lockMaintenanceCut(Member member, String errorPrefix, long fenceMillis) throws Exception {
        return lockJournalCuts(Map.of(member.key(), member), errorPrefix, fenceMillis, true).get(member.key());
    }

    private Map<MemberKey,LockedCut> lockJournalCuts(Map<MemberKey,Member> members, String errorPrefix,
                                                    long fenceMillis, boolean allowMaintenance) throws Exception {
        var tasks = new TreeMap<String,List<Member>>();
        for (Member member : members.values())
            tasks.computeIfAbsent(member.config.pipelineId, ignored -> new ArrayList<>()).add(member);
        var cuts = new TreeMap<MemberKey,LockedCut>(ORDER);
        for (var task : tasks.values()) {
            Member first = task.getFirst();
            var settings = first.config.existingJournalSettings();
            String fingerprint = first.fingerprint();
            for (Member peer : task.subList(1, task.size())) {
                var other = peer.config.existingJournalSettings();
                if (!fingerprint.equals(peer.fingerprint()) || !settings.driver.equals(other.driver)
                        || !settings.url.equals(other.url) || !settings.namespace.equals(other.namespace)
                        || !Objects.equals(settings.username, other.username))
                    throw new IllegalArgumentException(errorPrefix + "_JOURNAL_MISMATCH");
            }
            var journal = hold(new JdbcJournal(settings));
            var connection = hold(journal.connect());
            guards.add(hold(new RepairConnectionGuard(connection, fenceMillis)));
            connection.setAutoCommit(false);
            var state = new TreeMap<>(journal.assignmentLock(connection));
            if (!allowMaintenance) {
                ReceiptMigrations.requireInactive(state);
                TargetDataMaintenance.requireInactive(state);
            }
            if (state.get("owner") != null && (long) state.get("lease") > journal.now(connection))
                throw new IllegalStateException(errorPrefix + "_STOP_WORKER_REQUIRED");
            journal.verifyIdentity(connection, fingerprint, first.config.subscribers());
            var subscribers = journal.subscriptions(connection).stream()
                    .collect(Collectors.toMap(subscriber -> subscriber.id, subscriber -> subscriber));
            for (Member member : task) {
                var cut = new Cut(member.key(), state, subscribers.get(member.target.id));
                cuts.put(member.key(), new LockedCut(cut, journal, connection));
            }
        }
        return cuts;
    }

    private final List<AutoCloseable> resources = new ArrayList<>();
    private final List<RepairConnectionGuard> guards = new ArrayList<>();

    <T extends AutoCloseable> T hold(T resource) {
        resources.add(resource);
        return resource;
    }

    void verify() {
        verify(0);
    }

    void verify(long remainingMillis) {
        for (var guard : guards) guard.verify(remainingMillis);
    }

    @Override public void close() throws Exception {
        Exception failure = null;
        for (var resource : resources.reversed()) {
            try {
                resource.close();
            } catch (Exception close) {
                if (failure == null) failure = close;
                else failure.addSuppressed(close);
            }
        }
        if (failure != null) throw failure;
    }
}
