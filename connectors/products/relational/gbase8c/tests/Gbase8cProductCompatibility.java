package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;

import java.nio.file.Path;
import io.github.rivomesh.platform.Gbase8cWorkspaceCompatibility;
import java.util.LinkedHashMap;
import java.util.List;

/** Run against the same native server and schema with each artifact. */
public final class Gbase8cProductCompatibility {
    private static final String DOCUMENT = """
            formatVersion: 1
            pipelineId: gbase8c-source-proof
            nodeId: local
            source:
              type: GBASE_8C
              topology: SINGLE
              database: postgres
              username: rivomesh_writer
              clusterId: gbase8c-proof
              jdbc:
                url: jdbc:gbase8c://%s/postgres
            databases: [migration_source]
            sourceTables: {migration_source: [orders]}
            targets:
              - id: pg
                product: POSTGRESQL
                url: jdbc:postgresql://example:5432/target
                username: unused
                metadataSchema: sync_meta
                mappings: {migration_source: business}
                syncMode: SNAPSHOT_ONLY
            """;

    public static void main(String[] args) throws Exception {
        String address = args[0];
        String password = System.getenv("GBASE_8C_FIXTURE_PASSWORD");
        String document = DOCUMENT.formatted(address);
        if ("missing".equals(args[1])) {
            try {
                PipelineConfig.parse(document, Path.of("."));
                throw new AssertionError("Core accepted an uninstalled database source");
            } catch (IllegalArgumentException | IllegalStateException failure) {
                if (!"DATABASE_SOURCE_PROVIDER_NOT_INSTALLED".equals(failure.getMessage())) throw failure;
            }
            return;
        }
        var config = PipelineConfig.parse(document, Path.of("."));
        config.source.password = password;
        var evidence = new LinkedHashMap<String, Object>();
        evidence.put("fingerprint", config.fingerprint());
        try (var source = PipelineSources.open(config, "gbase8c-proof-generation")) {
            var table = source.discover().getFirst();
            var position = source.position();
            source.validateFailover(position, List.of(position));
            evidence.put("position", position);
            evidence.put("table", table);
            try (var snapshot = source.snapshot(table)) {
                if (!position.equals(snapshot.baseline())) throw new AssertionError("Snapshot cut drifted");
                var rows = snapshot.next(10);
                if (rows.size() != 2) throw new AssertionError("Fixture rows missing");
                evidence.put("rows", rows);
            }
        }

        evidence.put("workspace", Gbase8cWorkspaceCompatibility.observe("jdbc:gbase8c://" + address + "/postgres", password));

        var target = new PipelineConfig.Target();
        target.setProductId("GBASE_8C");
        target.url = "jdbc:gbase8c://" + address + "/postgres";
        evidence.put("driver", PipelineConfig.targetDriver(target));
        String outputDocument = document.replace("POSTGRESQL", "GBASE_8C")
                .replace("jdbc:postgresql://example:5432/target", target.url);
        var destination = PipelineConfig.parse(outputDocument, Path.of("."));
        evidence.put("targetFingerprint", destination.fingerprint());
        evidence.put("targetProduct", destination.targets.getFirst().productId());
        evidence.put("targetReceiptDriver", destination.targetSettings(destination.targets.getFirst(), "proof").driver);
        config.journal.setProductId("GBASE_8C");
        config.journal.mode = "EXTERNAL";
        config.journal.namespace = "migration_journal";
        config.journal.url = target.url;
        config.journal.username = "rivomesh_writer";
        config.journal.password = password;
        var journal = config.journalSettings();
        var journalEvidence = JdbcJournal.inspectExternal(journal);
        evidence.put("journal", List.of(journalEvidence.get("product"), journalEvidence.get("namespace"),
                journalEvidence.get("check")));
        System.out.println(Codec.encode(evidence));
    }
}
