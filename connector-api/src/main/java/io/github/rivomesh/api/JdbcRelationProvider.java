package io.github.rivomesh.api;

import java.util.Set;

/** Relation catalog variants whose native dictionary depends on the observed connection topology. */
public interface JdbcRelationProvider {
    enum Topology { DEFAULT, STANDALONE }

    Set<String> products();

    default JdbcWorkspaceProvider.CatalogProtocol fallbackProtocol() { return null; }

    default String catalogCapability(String product) { return null; }

    /** Optional query for deployments with a distinct distributed catalog. */
    default JdbcWorkspaceProvider.CatalogQuery distributedCatalog(
            String product, JdbcWorkspaceProvider.ObjectKind kind, String schema, String table) { return null; }

    JdbcWorkspaceProvider.RelationReader reader(String product, Topology topology);
}
