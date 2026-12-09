package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcTargetObjectMigration;
import io.github.rivomesh.api.JdbcTargetObjectMigration.Cut;
import io.github.rivomesh.api.JdbcTargetObjectMigration.Member;
import io.github.rivomesh.api.JdbcTargetObjectMigration.MemberKey;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public final class ProductTargetObjectMigrations {
    private static final class Installed {
        private static final Map<String, JdbcTargetObjectMigration> MIGRATIONS = load();
    }

    private ProductTargetObjectMigrations() {}

    private static Map<String, JdbcTargetObjectMigration> load() {
        var migrations = new java.util.HashMap<String, JdbcTargetObjectMigration>();
        for (var migration : java.util.ServiceLoader.load(JdbcTargetObjectMigration.class)) {
            for (String product : migration.products()) {
                if (!MessageConnectors.productId(product) || migrations.putIfAbsent(product, migration) != null)
                    throw new IllegalStateException("TARGET_OBJECT_MIGRATION_PROVIDER_INVALID");
            }
        }
        return Map.copyOf(migrations);
    }

    public static JdbcTargetObjectMigration find(String product) {
        var vendor = JdbcVendorProfiles.find(product);
        var registered = vendor == null ? null : vendor.targetObjectMigration();
        return registered != null || product == null ? registered : Installed.MIGRATIONS.get(product);
    }

    public static JdbcTargetObjectMigration.Result migrate(String product, String errorPrefix, PipelineConfig config,
            String targetId, String receipt, List<TargetMigrationJournals.Subscription> subscriptions) throws Exception {
        var migration = find(product);
        if (migration == null) throw new IllegalStateException(errorPrefix + "_PROFILE_UNSUPPORTED");
        if (receipt != null && !receipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(errorPrefix + "_RECEIPT_INVALID");

        var primary = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                product, errorPrefix + "_PROFILE_UNSUPPORTED");
        var members = new TreeMap<TargetMigrationJournals.MemberKey, TargetMigrationJournals.Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        var peers = new ArrayList<Member>();
        for (var subscription : subscriptions) {
            var peer = TargetMigrationJournals.member(subscription, product, errorPrefix + "_PROFILE_UNSUPPORTED");
            if (members.putIfAbsent(peer.key(), peer) != null)
                throw new IllegalArgumentException(errorPrefix + "_DUPLICATE_SUBSCRIPTION");
            peers.add(destination(peer));
        }
        try (var journals = new TargetMigrationJournals()) {
            return migration.migrate(destination(primary), peers, receipt, new JdbcTargetObjectMigration.Fences() {
                @Override public Map<MemberKey, Cut> lock(String prefix, long milliseconds) throws Exception {
                    var cuts = new TreeMap<MemberKey, Cut>(JdbcTargetObjectMigration.ORDER);
                    journals.lockCuts(members, prefix, milliseconds).forEach((key, cut) -> {
                        var translated = new MemberKey(key.pipelineId(), key.targetId());
                        cuts.put(translated, new Cut(translated, cut.task(), cut.subscriber()));
                    });
                    return cuts;
                }

                @Override public void verify(long milliseconds) { journals.verify(milliseconds); }
            });
        }
    }

    private static Member destination(TargetMigrationJournals.Member member) {
        var target = member.target;
        return new Member(new MemberKey(member.config.pipelineId, target.id), member.fingerprint(), target.metadataSchema,
                Set.copyOf(target.routing().namespaces()), () -> {
                    var settings = member.config.targetSettings(target, null);
                    return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
                });
    }
}
