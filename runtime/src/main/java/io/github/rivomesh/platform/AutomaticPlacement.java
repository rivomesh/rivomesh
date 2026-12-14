package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.JdbcTargets;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Bounded candidate probes for execution profiles that require qualified placement. */
final class AutomaticPlacement {
    private static final List<String> WORKER_COMPONENTS=List.of("io.github.rivomesh.Main","io.github.rivomesh.PipelineMain");

    private AutomaticPlacement(){}

    static boolean applies(JsonNode definition){
        if(!PipelineConfig.hasCurrentFormat(definition))return false;
        JsonNode journal=definition.path("journal"),targets=definition.path("targets");
        String source=DatabaseSources.v1Product(definition.path("source"));
        if (DatabaseSources.supportsLegacyTask(source, LegacyTaskFeature.QUALIFIED_PLACEMENT) && "LOCAL".equals(journal.path("mode").asText("LOCAL"))
                && targets.isArray()) {
            for (JsonNode target : targets) {
                if ("ANALYTICAL".equals(target.path("connectorKind").asText())
                        || AnalyticalTargets.external(target.path("product").asText()))
                    return true;
            }
        }
        if(!sourcePlacement(source)||!"EXTERNAL".equals(journal.path("mode").asText())
                ||!journalPlacement(journal.path("product").asText(JournalStores.defaultProduct()))
                ||journal.hasNonNull("writerAssignment")||journal.path("managedWriter").asBoolean()
                ||!targets.isArray()||targets.isEmpty())return false;
        for(JsonNode target:targets)if(!targetPlacement(target.path("product").asText()))return false;
        return true;
    }

    private static boolean sourcePlacement(String product) {
        return DatabaseSources.supportsLegacyTask(product, LegacyTaskFeature.QUALIFIED_PLACEMENT)
                || JdbcWorkspaces.reviewedTransactions(product);
    }

    private static boolean targetPlacement(String product) {
        return JdbcTargets.legacyPlacementDriver(product) != null || JdbcWorkspaces.reviewedTransactions(product);
    }

    private static boolean journalPlacement(String product) {
        if (JournalStores.legacyPlacementProbe(product) != null) return true;
        var store = JournalStores.find(product);
        if (store != null && store.features().contains(JournalStoreProvider.Feature.QUALIFIED_PLACEMENT))
            return true;
        // The V1 journal provider supported placement before it advertised a dedicated capability.
        return JournalStores.defaultProduct().equals(product) && JdbcWorkspaces.reviewedTransactions(product);
    }

    static Map<String,Object> receipt(TaskRequest probe){
        return Map.of("state","ELIGIBLE","configurationSha256",probe.identityHash);
    }

    static List<String> workerComponents(PipelineConfig pipeline){
        var components = new java.util.LinkedHashSet<>(WORKER_COMPONENTS);
        String sourceProduct = pipeline.effectiveSourceType();
        var legacyJournal = JournalStores.legacyPlacementProbe(pipeline.journal.productId());
        if (legacyJournal != null) components.add(legacyJournal.connectionProfile().driver());
        for (var target : pipeline.targets) {
            var driver = JdbcTargets.legacyPlacementDriver(target.productId());
            if (driver != null) components.add(driver);
        }
        var source = DatabaseSources.find(sourceProduct);
        if (source != null) components.addAll(source.workerDependencies());
        var journal = JournalStores.connectionProfile(pipeline.journal.productId());
        if (journal != null && !"LOCAL".equals(pipeline.journal.mode)) components.add(journal.driver());
        for (var target : pipeline.targets) {
            var workspace = JdbcWorkspaces.find(target.productId());
            if (workspace != null && workspace.jdbcConnectionProfile() != null) components.add(workspace.driver());
        }
        if ("LOCAL".equals(pipeline.journal.mode)) components.add(EmbeddedStorage.require().driver());
        return List.copyOf(components);
    }

    static void requireWorker(PipelineConfig pipeline,Map<String,String> environment)throws Exception{
        if(Runtime.version().feature()!=21||!Files.isExecutable(TaskWorker.Jvm.javaExecutable()))
            throw new TaskService.Conflict("PLACEMENT_WORKER_UNAVAILABLE");
        requireLauncher(environment);
        ClassLoader loader=TaskWorker.class.getClassLoader();
        try{
            for(String component:workerComponents(pipeline))Class.forName(component,false,loader);
        }catch(ClassNotFoundException|LinkageError unavailable){
            throw new TaskService.Conflict("PLACEMENT_WORKER_COMPONENT_UNAVAILABLE");
        }
    }

    private static void requireLauncher(Map<String,String> environment)throws Exception{
        Process launcher;
        try{
            ProcessBuilder check=new ProcessBuilder(TaskWorker.Jvm.javaExecutable().toString(),"-version").redirectErrorStream(true);
            check.environment().clear();check.environment().putAll(environment);
            launcher=check.start();
        }catch(java.io.IOException unavailable){
            throw new TaskService.Conflict("PLACEMENT_WORKER_UNAVAILABLE");
        }
        try{
            if(!launcher.waitFor(3,TimeUnit.SECONDS)||launcher.exitValue()!=0)
                throw new TaskService.Conflict("PLACEMENT_WORKER_UNAVAILABLE");
            try(var output=launcher.getInputStream()){
                String version=new String(output.readNBytes(2048),StandardCharsets.US_ASCII).lines()
                        .filter(line->line.startsWith("openjdk version ")||line.startsWith("java version ")).findFirst().orElse("");
                int start=version.indexOf('"')+1;
                if(start==0||!version.startsWith("21",start)||version.length()<=start+2||!Set.of('.','"','-').contains(version.charAt(start+2)))
                    throw new TaskService.Conflict("PLACEMENT_WORKER_UNAVAILABLE");
            }
        }finally{
            if(launcher.isAlive())launcher.destroyForcibly();
        }
    }

    static void probeJournal(PipelineConfig pipeline)throws Exception{
        var journal = pipeline.journal;
        if ("LOCAL".equals(journal.mode)) return;
        var provider = JournalStores.provider(journal.productId());
        var profile = provider == null ? null : provider.connectionProfile();
        var legacy = profile == null ? JournalStores.legacyPlacementProbe(journal.productId()) : null;
        if (legacy == null && (profile == null || profile.probeTimeoutSeconds() <= 0))
            throw new TaskService.Conflict("PLACEMENT_JOURNAL_UNAVAILABLE");
        var endpoint = legacy == null ? profile : legacy.connectionProfile();
        try (var connection = io.github.rivomesh.JdbcConnections.hasManagedCaReference(journal.url)
                ? WorkerJdbcTrust.openBounded(endpoint.driver(), journal.url, journal.username, journal.password,
                        legacy == null ? Map.of("connectTimeout", "3", "loginTimeout", "4", "socketTimeout", "4")
                                : Map.of("connectTimeout", "3000", "socketTimeout", "4000"))
                : legacy == null ? provider.connectProbe(journal.url, journal.username, journal.password)
                        : legacy.connect(journal.url, journal.username, journal.password)) {
            if (connection == null) throw new TaskService.Conflict("PLACEMENT_JOURNAL_UNAVAILABLE");
            connection.setReadOnly(true);
            try (var statement = connection.createStatement()) {
                if (profile != null) statement.setQueryTimeout(profile.probeTimeoutSeconds());
                try (var found = statement.executeQuery("SELECT 1")) {
                    if (!found.next() || found.getInt(1) != 1)
                        throw new TaskService.Conflict("PLACEMENT_JOURNAL_UNAVAILABLE");
                }
            }
        } catch (java.sql.SQLException unavailable) {
            throw new TaskService.Conflict("PLACEMENT_JOURNAL_UNAVAILABLE");
        }
    }

    static void probeConnectors(PipelineConfig pipeline) throws Exception {
        for (var target : pipeline.targets) {
            if (target.providedAnalytical()) {
                AnalyticalTargets.probe(target.productId(), pipeline.analyticalSettings(target, "placement-probe"));
            }
        }
    }
}
