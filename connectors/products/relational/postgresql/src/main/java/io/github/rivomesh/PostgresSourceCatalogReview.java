package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider.FailureCatalog;
import io.github.rivomesh.api.DatabaseSourceProvider.RecoveryCatalog;
import io.github.rivomesh.cdc.PostgresRelationEvidence;
import io.github.rivomesh.cdc.PostgresTruncateEvidence;
import io.github.rivomesh.cdc.TableSchema;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Catalog inspection for failed native publication messages. */
final class PostgresSourceCatalogReview {
    static final RecoveryCatalog PROFILE = new RecoveryCatalog("CURRENT_POSTGRESQL_PUBLICATION_VS_JOURNAL",
            (table, column) -> table.properties.get("pg.modifier." + column.name),
            List.of(
                    new FailureCatalog<>("blockedRelationEvent", "blockedRelationCatalog", null, PostgresRelationEvidence.class,
                            (source, event) -> source instanceof PostgresqlCapture capture
                                    ? compareBlockedPostgresRelation(event, capture.recordedTables()) : null),
                    new FailureCatalog<>("blockedTruncateEvent", "blockedTruncateCatalog", "postgresTruncateReviewAvailable", PostgresTruncateEvidence.class,
                            (source, event) -> source instanceof PostgresqlCapture capture
                                    ? compareBlockedPostgresTruncate(event, capture.recordedTables()) : null)),
            Set.of(PostgresTruncateEvidence.FAILURE_CODE));

    private PostgresSourceCatalogReview() {}

    static Map<String, Object> compareBlockedPostgresRelation(PostgresRelationEvidence event,
                                                              Map<Integer, TableSchema> publication) {
        TableSchema table = publication.get((int) event.relationOid());
        if (table == null) {
            for (var entry : publication.entrySet()) {
                if (sameRelationName(event, entry.getValue())) {
                    return Map.of("state", "RELATION_REPLACED", "currentRelationOid",
                            Integer.toUnsignedLong(entry.getKey()));
                }
            }
            return Map.of("state", "RELATION_NOT_PUBLISHED");
        }
        if (!sameRelationName(event, table)) return Map.of("state", "RELATION_RENAMED");
        // Publication discovery validates REPLICA IDENTITY FULL for all returned tables.
        if (!"f".equals(event.replicaIdentity())) return Map.of("state", "REPLICA_IDENTITY_CHANGED");
        if (event.columns().size() != table.columns.size()) return Map.of("state", "COLUMN_LAYOUT_CHANGED");
        for (int index = 0; index < table.columns.size(); index++) {
            var original = event.columns().get(index);
            String current = table.columns.get(index).name;
            if (!original.name().equals(current)
                    || !Long.toString(original.typeOid()).equals(table.properties.get("pg.oid." + current))
                    || !Integer.toString(original.typeModifier()).equals(table.properties.get("pg.modifier." + current))) {
                return Map.of("state", "COLUMN_LAYOUT_CHANGED");
            }
        }
        return Map.of("state", "MATCH");
    }

    private static boolean sameRelationName(PostgresRelationEvidence event, TableSchema table) {
        return event.namespace().equals(table.database) && event.relation().equals(table.name);
    }

    static Map<String, Object> compareBlockedPostgresTruncate(PostgresTruncateEvidence event,
                                                               Map<Integer, TableSchema> publication) {
        var names = new TreeMap<String, Map.Entry<Integer, TableSchema>>();
        for (var entry : publication.entrySet()) {
            TableSchema table = entry.getValue();
            names.put(table.database + "\u0000" + table.name, entry);
        }
        var relations = new ArrayList<Map<String, Object>>(event.relations().size());
        for (var recorded : event.relations()) {
            int oid = (int) recorded.relationOid();
            TableSchema current = publication.get(oid);
            boolean nameKnown = recorded.recordedNamespace() != null;
            if (current != null) {
                String state = !nameKnown ? "OID_MATCH_WITHOUT_RECORDED_NAME" :
                        recorded.recordedNamespace().equals(current.database)
                                && recorded.recordedRelation().equals(current.name) ? "MATCH" : "RELATION_RENAMED";
                relations.add(truncateRelation(state, recorded.relationOid(), oid, current));
                continue;
            }
            var replacement = nameKnown ? names.get(recorded.recordedNamespace() + "\u0000" + recorded.recordedRelation()) : null;
            if (replacement != null) {
                relations.add(truncateRelation("RELATION_REPLACED", recorded.relationOid(),
                        replacement.getKey(), replacement.getValue()));
            } else {
                relations.add(Map.of("state", "RELATION_NOT_PUBLISHED", "relationOid", recorded.relationOid()));
            }
        }
        return Map.of("state", "CHECKED", "scope", "CURRENT_POSTGRESQL_PUBLICATION", "relations", relations);
    }

    private static Map<String, Object> truncateRelation(String state, long recordedOid, int currentOid, TableSchema table) {
        return Map.of("state", state, "relationOid", recordedOid, "currentRelationOid", Integer.toUnsignedLong(currentOid),
                "currentNamespace", table.database, "currentRelation", table.name);
    }

}
