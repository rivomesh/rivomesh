package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcReceiptLayout;
import io.github.rivomesh.api.JdbcReceiptLayout.ObjectId;
import io.github.rivomesh.api.JdbcReceiptLayout.SubscriptionReceipt;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.TargetMigrationJournals.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Orchestrates an offline move of JDBC target receipts and ownership across fenced subscriptions. */
public final class JdbcTargetReceiptMigration {
    private JdbcTargetReceiptMigration() {}

    public record Result(String pipelineId, String target, String schema, String generation, long acknowledged,
                         String prefix, String checkpointSha256, int affectedSubscriptions) {}

    public record OwnershipResult(String schema, String table, long objectId, int affectedSubscriptions,
                                  String checkpointSha256) {}

    public static Result migrate(String errorPrefix, PipelineConfig config, String targetId, String rollbackReceipt,
                                 List<Subscription> peers) throws Exception {
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(errorPrefix + "_RECEIPT_INVALID");
        Member primary = member(errorPrefix, new Subscription(config, targetId));
        String schema = primary.target.metadataSchema;
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        var schemas = new TreeSet<>(primary.target.routing().namespaces());
        for (var peer : peers) {
            Member declared = member(errorPrefix, peer);
            requireSameProduct(errorPrefix, primary, declared);
            if (!schema.equals(declared.target.metadataSchema))
                throw new IllegalArgumentException(errorPrefix + "_SCHEMA_MISMATCH");
            if (members.putIfAbsent(declared.key(), declared) != null)
                throw new IllegalArgumentException(errorPrefix + "_DUPLICATE_SUBSCRIPTION");
            schemas.addAll(declared.target.routing().namespaces());
        }
        var layout = migration(errorPrefix, primary.target).layout();
        var names = layout.names();
        String from = rollbackReceipt == null ? names.legacyReceiptPrefix() : names.currentReceiptPrefix();
        String to = rollbackReceipt == null ? names.currentReceiptPrefix() : names.legacyReceiptPrefix();
        try (var journals = new TargetMigrationJournals(); var db = connect(errorPrefix, primary)) {
            db.setAutoCommit(false);
            layout.configure(db);
            if (!peers.isEmpty()) requireSameDatabase(errorPrefix, db, primary.key(), members, layout);
            var cuts = journals.lockCuts(members, errorPrefix);
            var tables = layout.objects(db, schema, from, to, names.receiptSuffixes());
            var owners = layout.owners(db, schemas, names.legacyOwnership(), names.currentOwnership());
            var locks = new TreeSet<>(owners);
            for (var table : tables) locks.add(layout.relationName(new Relation(schema, table.name())));
            layout.lock(db, locks);
            if (!tables.equals(layout.objects(db, schema, from, to, names.receiptSuffixes()))
                    || !owners.equals(layout.owners(db, schemas, names.legacyOwnership(), names.currentOwnership())))
                throw new IllegalStateException(errorPrefix + "_CATALOG_CHANGED");
            layout.requireReleasedWriter(db, schema);
            var handoff = names.writerHandoff(schema, from);
            if (tables.stream().anyMatch(table -> table.name().equals(handoff.name())))
                layout.requireNoWriterHandoff(db, handoff);
            verifyReceipts(errorPrefix, db, names.job(schema, from), members, cuts, layout);
            String proof = proof(db, schema, from, tables, owners, cuts.values(), layout);
            if (rollbackReceipt != null && !rollbackReceipt.equals(proof))
                throw new IllegalStateException(errorPrefix + "_CHECKPOINT_CHANGED");

            for (var table : tables) {
                layout.rename(db, new Relation(schema, table.name()), table.oid(), from, to,
                        rename(table.name(), from, to), null);
            }
            var after = layout.objects(db, schema, to, from, names.receiptSuffixes());
            if (!after.equals(tables.stream().map(table -> new ObjectId(table.oid(), rename(table.name(), from, to))).toList())
                    || !proof.equals(proof(db, schema, to, after, owners, cuts.values(), layout)))
                throw new IllegalStateException(errorPrefix + "_CHECKPOINT_CHANGED");
            journals.verify();
            db.commit();
            Cut cut = cuts.get(primary.key());
            return new Result(config.pipelineId, targetId, schema, (String) cut.task().get("generation"),
                    cut.subscriber().acknowledged, to, proof, cuts.size());
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException(errorPrefix + "_LOCK_UNAVAILABLE", failure);
            if ("42P07".equals(failure.getSQLState()) || "42710".equals(failure.getSQLState()))
                throw new IllegalStateException(errorPrefix + "_NAME_COLLISION", failure);
            throw failure;
        }
    }

    public static OwnershipResult migrateOwnership(String errorPrefix, String ownershipErrorPrefix, PipelineConfig config, String targetId, String schema,
                                                   String rollbackReceipt, List<Subscription> peers) throws Exception {
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(errorPrefix + "_RECEIPT_INVALID");
        Member primary = member(errorPrefix, new Subscription(config, targetId));
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        for (var peer : peers) {
            Member declared = member(errorPrefix, peer);
            requireSameProduct(errorPrefix, primary, declared);
            if (members.putIfAbsent(declared.key(), declared) != null)
                throw new IllegalArgumentException(errorPrefix + "_DUPLICATE_SUBSCRIPTION");
        }
        var layout = migration(errorPrefix, primary.target).layout();
        var names = layout.names();
        var locks = new TreeSet<String>();
        for (Member member : members.values()) {
            if (!member.target.routing().namespaces().contains(schema))
                throw new IllegalArgumentException(ownershipErrorPrefix + "_SCHEMA_NOT_MAPPED");
            locks.add(layout.relationName(names.job(member.target.metadataSchema, names.currentReceiptPrefix())));
        }
        String from = rollbackReceipt == null ? names.legacyOwnership() : names.currentOwnership();
        String to = rollbackReceipt == null ? names.currentOwnership() : names.legacyOwnership();
        var owner = new Relation(schema, from);
        locks.add(layout.relationName(owner));
        try (var journals = new TargetMigrationJournals(); var db = connect(errorPrefix, primary)) {
            db.setAutoCommit(false);
            layout.configure(db);
            if (!peers.isEmpty()) requireSameDatabase(errorPrefix, db, primary.key(), members, layout);
            var cuts = journals.lockCuts(members, errorPrefix);
            for (Member member : members.values()) layout.requireCurrentLayout(db, member.target.metadataSchema);
            long oid = layout.ownership(db, schema, from, to);
            layout.lock(db, locks);
            if (oid != layout.ownership(db, schema, from, to))
                throw new IllegalStateException(errorPrefix + "_CATALOG_CHANGED");
            String proof = ownershipProof(errorPrefix, ownershipErrorPrefix, db, schema, from, oid, members, cuts, layout);
            if (rollbackReceipt != null && !rollbackReceipt.equals(proof))
                throw new IllegalStateException(errorPrefix + "_CHECKPOINT_CHANGED");
            layout.renameOwnership(db, owner, oid, to);
            if (oid != layout.ownership(db, schema, to, from) || !proof.equals(ownershipProof(errorPrefix, ownershipErrorPrefix, db, schema, to, oid, members, cuts, layout)))
                throw new IllegalStateException(errorPrefix + "_CHECKPOINT_CHANGED");
            journals.verify();
            db.commit();
            return new OwnershipResult(schema, to, oid, cuts.size(), proof);
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException(errorPrefix + "_LOCK_UNAVAILABLE", failure);
            if ("42P07".equals(failure.getSQLState()) || "42710".equals(failure.getSQLState()))
                throw new IllegalStateException(errorPrefix + "_NAME_COLLISION", failure);
            throw failure;
        }
    }

    private static String ownershipProof(String errorPrefix, String ownershipErrorPrefix, Connection db, String schema, String table, long oid, Map<MemberKey,Member> members,
                                         Map<MemberKey,Cut> cuts, JdbcReceiptLayout layout) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        add(digest, Codec.encode(List.of(schema, oid, cuts.values())));
        var names = layout.names();
        for (var entry : members.entrySet()) {
            var key = entry.getKey();
            Member member = entry.getValue();
            var job = names.job(member.target.metadataSchema, names.currentReceiptPrefix());
            var receipt = layout.subscription(db, job, key.pipelineId(), key.targetId());
            verifyReceipt(errorPrefix, receipt, member, cuts.get(key));
            add(digest, receipt.serialized());
        }
        layout.ownershipRows(db, new Relation(schema, table), receipt -> {
            Cut cut = cuts.get(new MemberKey(receipt.pipelineId(), receipt.subscriptionId()));
            if (cut == null) throw new IllegalStateException(ownershipErrorPrefix + "_SUBSCRIPTION_MISSING");
            if (!Objects.equals(cut.task().get("generation"), receipt.generation()))
                throw new IllegalStateException(errorPrefix + "_IDENTITY_MISMATCH");
            add(digest, receipt.serialized());
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    private static Member member(String errorPrefix, Subscription subscription) {
        var config = subscription.config();
        var target = config.targets.stream().filter(item -> item.id.equals(subscription.targetId())).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("SINK_ID_INVALID"));
        migration(errorPrefix, target);
        return new Member(config, target);
    }

    private static JdbcTargets.ReceiptMigration migration(String errorPrefix, PipelineConfig.Target target) {
        var profile = JdbcTargets.receiptMigration(target);
        if (profile == null) throw new IllegalArgumentException(errorPrefix + "_PROFILE_UNSUPPORTED");
        return profile;
    }

    private static void requireSameProduct(String errorPrefix, Member primary, Member peer) {
        var first = migration(errorPrefix, primary.target);
        var other = migration(errorPrefix, peer.target);
        if (!first.family().equals(other.family()) || !first.layout().names().equals(other.layout().names()))
            throw new IllegalArgumentException(errorPrefix + "_PROFILE_UNSUPPORTED");
    }

    private static Connection connect(String errorPrefix, Member member) throws SQLException {
        var target = member.target;
        var db = JdbcConnections.open(member.config.targetSettings(target, null).driver, target.url, target.username, target.password);
        try {
            if (!migration(errorPrefix, target).serverCheck().matches(db))
                throw new IllegalArgumentException(errorPrefix + "_PROFILE_UNSUPPORTED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static void requireSameDatabase(String errorPrefix, Connection db, MemberKey primary, Map<MemberKey,Member> members,
                                            JdbcReceiptLayout layout) throws SQLException {
        // Advisory locks are database-scoped. This also verifies aliases without requiring superuser catalog access.
        long challenge = new SecureRandom().nextLong();
        if (!layout.lockDatabase(db, challenge))
            throw new IllegalStateException(errorPrefix + "_LOCK_UNAVAILABLE");
        for (var entry : members.entrySet()) {
            if (primary.equals(entry.getKey())) continue;
            try (var peer = connect(errorPrefix, entry.getValue())) {
                peer.setAutoCommit(false);
                if (layout.lockDatabase(peer, challenge))
                    throw new IllegalArgumentException(errorPrefix + "_DATABASE_MISMATCH");
            }
        }
    }

    private static void verifyReceipts(String errorPrefix, Connection db, Relation job, Map<MemberKey,Member> members,
                                       Map<MemberKey,Cut> cuts, JdbcReceiptLayout layout) throws SQLException {
        var found = new HashSet<MemberKey>();
        layout.subscriptions(db, job, receipt -> {
            var key = new MemberKey(receipt.pipelineId(), receipt.subscriptionId());
            var cut = cuts.get(key);
            if (cut == null || !found.add(key))
                throw new IllegalStateException(errorPrefix + "_SHARED_SCHEMA");
            verifyReceipt(errorPrefix, receipt, members.get(key), cut);
        });
        if (found.size() != members.size())
            throw new IllegalStateException(errorPrefix + "_SUBSCRIPTION_MISSING");
    }

    private static void verifyReceipt(String errorPrefix, SubscriptionReceipt receipt, Member member, Cut cut) {
        if (!member.fingerprint().equals(receipt.fingerprint())
                || !Objects.equals(cut.task().get("generation"), receipt.generation()))
            throw new IllegalStateException(errorPrefix + "_IDENTITY_MISMATCH");
        Long epoch = receipt.epoch(), acknowledged = receipt.sequence();
        if (epoch == null || epoch < 0 || epoch > (long) cut.task().get("epoch")
                || acknowledged == null || acknowledged < 0 || acknowledged != cut.subscriber().acknowledged
                || acknowledged >= (long) cut.task().get("next"))
            throw new IllegalStateException(errorPrefix + "_CHECKPOINT_MISMATCH");
    }

    private static String proof(Connection db, String schema, String prefix, List<ObjectId> tables, Set<String> owners,
                                Collection<Cut> cuts, JdbcReceiptLayout layout) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        if (cuts.size() == 1) {
            // Preserve receipts issued by the single-subscription command.
            Cut cut = cuts.iterator().next();
            add(digest, Codec.encode(List.of(schema, cut.task(), cut.subscriber())));
        } else {
            add(digest, Codec.encode(List.of(schema, cuts)));
        }
        for (var table : tables) {
            add(digest, Codec.encode(List.of(table.oid(), table.name().substring(prefix.length()))));
            layout.rows(db, layout.relationName(new Relation(schema, table.name())), row -> add(digest, row));
        }
        for (String owner : owners) {
            add(digest, Codec.encode(owner));
            layout.rows(db, owner, row -> add(digest, row));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void add(MessageDigest digest, String value) {
        digest.update(value.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
    }

    private static String rename(String name, String from, String to) {
        return to + name.substring(from.length());
    }

}
