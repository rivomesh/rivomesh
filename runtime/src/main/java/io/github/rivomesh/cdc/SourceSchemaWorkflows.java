package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourceSchemaMigrationProvider;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Compatibility entry points for stored schema approvals that require the host's task model. */
public final class SourceSchemaWorkflows {
    @FunctionalInterface
    public interface Cli {
        Object execute(PipelineConfig config, String[] arguments) throws Exception;
    }

    public record Command(String name, int argumentCount, String usage, boolean prettyPrint, Cli operation) {}

    @FunctionalInterface
    public interface SchemaHistory {
        List<TableSchema> read() throws Exception;
    }

    @FunctionalInterface
    public interface ConfirmCut {
        void verify() throws Exception;
    }

    public record Observation(Map<String, Object> state, SourcePosition checkpoint, String phase,
                              Map<String, Object> evidence, SchemaHistory schemaHistory, ConfirmCut cut,
                              Function<Throwable, String> errorCode) {}

    public record AutomaticReplay(String deferredCode, String replayedEvent, String outsideScopeEvent,
                                  String blockedEvent) {}

    public interface Workflow {
        String sourceProduct();
        String action();
        String pendingCode();
        String unsupportedCode();
        String appliedCode();

        boolean supports(PipelineConfig config);

        boolean canReview(PipelineConfig config, String failureCode);

        void validateApproval(String digest, String requestId);

        Map<String, Object> review(PipelineConfig config, long generation) throws Exception;

        Map<String, Object> apply(PipelineConfig config, long generation, String digest, String requestId,
                                  Runnable authorize) throws Exception;

        default boolean authorizeBeforeStop() { return false; }

        default void addReviewEvidence(PipelineConfig config, Observation observation, Map<String, Object> report) {}

        default List<Command> commands() { return List.of(); }

        default Map<String, Object> taskPolicy(PipelineConfig config) { return Map.of(); }

        default AutomaticReplay automatic(PipelineConfig config, String failureCode) { return null; }

        default String replay(PipelineConfig config, long generation, Runnable authorize, java.util.function.BiConsumer<String,Integer> progress) throws Exception {
            throw new IllegalStateException("SOURCE_DDL_AUTOMATIC_REPLAY_UNAVAILABLE");
        }
    }

    private record Registry(Map<String, Workflow> products, Map<String, Workflow> actions,
                            Map<String, Command> commands, Map<String, Workflow> pending) {}

    private static final Registry INSTALLED = load();

    private SourceSchemaWorkflows() {}

    private static Registry load() {
        Map<String, Workflow> products = new HashMap<>(), actions = new HashMap<>(), pending = new HashMap<>();
        Map<String, Command> commands = new HashMap<>();
        var workflows = new java.util.ArrayList<Workflow>();
        for (var provider : ServiceLoader.load(SourceSchemaMigrationProvider.class)) {
            ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
            workflows.add(new TransactionalWorkflow(provider));
        }
        for (var workflow : workflows) {
            register(products, workflow.sourceProduct(), workflow);
            register(actions, workflow.action(), workflow);
            register(pending, workflow.pendingCode(), workflow);
            for (var command : workflow.commands()) register(commands, command.name(), command);
        }
        return new Registry(Map.copyOf(products), Map.copyOf(actions), Map.copyOf(commands), Map.copyOf(pending));
    }

    private record TransactionalWorkflow(SourceSchemaMigrationProvider provider) implements Workflow {
        @Override public String sourceProduct() { return provider.sourceProduct(); }
        @Override public String action() { return provider.action(); }
        @Override public String pendingCode() { return provider.pendingCode(); }
        @Override public String unsupportedCode() { return provider.unsupportedCode(); }
        @Override public String appliedCode() { return provider.appliedCode(); }
        @Override public boolean authorizeBeforeStop() { return provider.authorizeBeforeStop(); }
        @Override public Map<String, Object> taskPolicy(PipelineConfig config) {
            return supports(config) ? provider.taskPolicy(new JdbcSchemaMigrationTask(config)) : Map.of();
        }
        @Override public AutomaticReplay automatic(PipelineConfig config, String failureCode) {
            if (!supports(config)) return null;
            var replay = provider.automatic(new JdbcSchemaMigrationTask(config), failureCode);
            return replay == null ? null : new AutomaticReplay(replay.deferredCode(), replay.replayedEvent(),
                    replay.outsideScopeEvent(), replay.blockedEvent());
        }
        @Override public String replay(PipelineConfig config, long generation, Runnable authorize, java.util.function.BiConsumer<String,Integer> progress) throws Exception {
            if (!supports(config)) throw new IllegalStateException(unsupportedCode());
            return provider.replay(new JdbcSchemaMigrationTask(config,progress), generation, authorize);
        }

        @Override public boolean supports(PipelineConfig config) {
            return sourceProduct().equals(config.effectiveSourceType()) && provider.supports(new JdbcSchemaMigrationTask(config));
        }

        @Override public boolean canReview(PipelineConfig config, String failureCode) {
            return supports(config) && provider.canReview(failureCode);
        }

        @Override public void validateApproval(String digest, String requestId) {
            provider.validateApproval(digest, requestId);
        }

        private JdbcSchemaMigrationTask task(PipelineConfig config) {
            if (!supports(config)) throw new IllegalStateException(unsupportedCode());
            return new JdbcSchemaMigrationTask(config);
        }

        @Override public Map<String, Object> review(PipelineConfig config, long generation) throws Exception {
            return provider.review(task(config), generation);
        }

        @Override public Map<String, Object> apply(PipelineConfig config, long generation, String digest,
                                                    String requestId, Runnable authorize) throws Exception {
            return provider.apply(task(config), generation, digest, requestId, authorize);
        }

        @Override public void addReviewEvidence(PipelineConfig config, Observation observation, Map<String, Object> report) {
            if (supports(config)) provider.addReviewEvidence(new JdbcSchemaMigrationTask(config),
                    new SourceSchemaMigrationProvider.Observation(observation.state(), observation.checkpoint(),
                            observation.phase(), observation.evidence(), observation.schemaHistory()::read,
                            observation.cut()::verify, observation.errorCode()), report);
        }

        @Override public List<Command> commands() {
            return provider.commands().stream().map(command -> new Command(command.name(), command.argumentCount(),
                    command.usage(), command.prettyPrint(), (config, args) -> command.operation().execute(task(config), args)))
                    .toList();
        }
    }

    private static <T> void register(Map<String, T> entries, String key, T value) {
        if (entries.putIfAbsent(key, value) != null)
            throw new IllegalStateException("SOURCE_DDL_WORKFLOW_DUPLICATE " + key);
    }

    public static Workflow forTask(PipelineConfig config) {
        return INSTALLED.products().get(config.effectiveSourceType());
    }

    public static Workflow forAction(String action) {
        var workflow = INSTALLED.actions().get(action);
        if (workflow == null) throw new IllegalStateException("SOURCE_DDL_REVIEW_UNAVAILABLE");
        return workflow;
    }

    public static boolean supports(PipelineConfig config) {
        var workflow = forTask(config);
        return workflow != null && workflow.supports(config);
    }

    public static boolean isPending(Object code) {
        return code instanceof String value && INSTALLED.pending().containsKey(value);
    }

    public static Command command(String[] arguments) {
        var command = INSTALLED.commands().get(arguments[0]);
        return command != null && command.argumentCount() == arguments.length ? command : null;
    }

    public static String usage() {
        return INSTALLED.commands().values().stream().map(Command::usage).sorted().collect(Collectors.joining("; "));
    }
}
