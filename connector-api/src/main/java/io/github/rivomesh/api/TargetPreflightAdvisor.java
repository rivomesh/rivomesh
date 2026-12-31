package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Read-only product observations for the source tables selected in a task. */
public interface TargetPreflightAdvisor {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    Map<String, ?> inspect(Task task, List<TableSchema> tables);
    default String cliBlock(Map<String, Object> evidence) { return null; }

    interface Task {
        String sourceProduct();
        /** Borrowed for a single inspection. The caller owns the reader and its lifetime. */
        default SourceAdapter openedSource() { return null; }
        /** Digest of the materialized connection references, never credentials. */
        default String connectionRevision() { return "DIRECT"; }
        boolean inlineIndexMetadata();
        boolean configuredCatalog();
        List<Target> targets();
        SourceAdapter openSource(String generation) throws Exception;
    }

    interface Target {
        String id();
        String product();
        String engine();
        boolean compatibilityCatalog();
        boolean snapshotOnly();
        String metadataSchema();
        Destination resolve(TableSchema table);
        void verifyRoutes(List<TableSchema> tables);
        List<IndexDecision> indexes(TableSchema table);
        Connection open(Map<String,String> properties) throws SQLException;
    }

    interface Tasks { Task load(Path path) throws Exception; }

    record Destination(String namespace, String table) {}
    record IndexDecision(String sourceName, String targetName, String action, String reason,
                         boolean unique, List<String> columns) {}
}
