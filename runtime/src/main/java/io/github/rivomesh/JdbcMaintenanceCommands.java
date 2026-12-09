package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.cdc.*;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Binds legacy CLI names to the shared stopped-task maintenance workflows. */
final class JdbcMaintenanceCommands {
    enum Operation {
        MOVE_ROUTE, REVIEW_HASH_KEY, APPLY_HASH_KEY, REVIEW_RESHAPE, APPLY_RESHAPE,
        REVIEW_DATABASE_ROUTE, APPLY_DATABASE_ROUTE, REVIEW_BUCKET_EXCHANGE, APPLY_BUCKET_EXCHANGE,
        REVIEW_BUCKET_EXPANSION, APPLY_BUCKET_EXPANSION, PRODUCT_LAYOUT,
        JDBC_LAYOUT, JDBC_OWNERSHIP, REVIEW_SOURCE_DDL, APPLY_SOURCE_DDL
    }

    record Command(String name, Operation operation, String errorPrefix, String unsupportedCode, Integer argumentCount, String product, String approvalAction, String ownershipErrorPrefix) {}

    private record Descriptor(List<Command> commands, List<String> routeUsage, List<String> layoutUsage,
                              List<String> sourceUsage) {}

    private static final Descriptor V1 = load();
    private static final Map<String, Command> COMMANDS = commands();

    private JdbcMaintenanceCommands() {}

    static Command find(String[] args) {
        var command = COMMANDS.get(args[0]);
        return command == null || command.argumentCount() != null && command.argumentCount() != args.length ? null : command;
    }

    static String routeUsage() { return String.join("; ", V1.routeUsage()); }
    static String layoutUsage() { return String.join("; ", V1.layoutUsage()); }
    static String sourceUsage() { return String.join("; ", V1.sourceUsage()); }

    static Object execute(Command command, PipelineConfig config, String[] args) throws Exception {
        return switch (command.operation()) {
            case MOVE_ROUTE -> {
                if(args.length!=4||!"--confirm-offline".equals(args[3]))
                    throw new IllegalArgumentException("ROUTE_CUTOVER_CONFIRM_OFFLINE_REQUIRED");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                yield RouteCutover.apply(config,candidate);
            }
            case REVIEW_HASH_KEY, REVIEW_RESHAPE -> {
                var plan = offlinePlanArguments(command).review(args);
                var candidate = PipelineConfig.load(plan.candidate());
                yield command.operation() == Operation.REVIEW_HASH_KEY
                        ? HashRekeyMaintenance.review(config, candidate, plan.maintenanceUrl(), plan.operation(),
                                plan.previousOperation(), plan.plan())
                        : StagedHashReshape.review(config, candidate, plan.operation(), plan.previousOperation(), plan.plan());
            }
            case APPLY_HASH_KEY, APPLY_RESHAPE -> {
                var plan = offlinePlanArguments(command).apply(args);
                var candidate = PipelineConfig.load(plan.candidate());
                yield command.operation() == Operation.APPLY_HASH_KEY
                        ? HashRekeyMaintenance.apply(config, candidate, plan.maintenanceUrl(), plan.plan(), plan.digest(), plan.abort())
                        : StagedHashReshape.apply(config, candidate, plan.plan(), plan.digest(), plan.abort());
            }
            case REVIEW_DATABASE_ROUTE -> {
                boolean export=args.length==5&&"--export-plan".equals(args[3]);
                boolean verify=args.length==7&&"--verify-plan".equals(args[3])&&"--expect-plan-sha256".equals(args[5]);
                if(args.length!=3&&!export&&!verify)throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_REVIEW_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                Object result;
                if(export)result=CrossDatabaseRoutePlan.export(config,candidate,Paths.get(args[4]));
                else if(verify)result=CrossDatabaseRoutePlan.verify(config,candidate,Paths.get(args[4]),args[6]);
                else result=CrossDatabaseRoutePreflight.review(config,candidate);
                yield result;
            }
            case APPLY_DATABASE_ROUTE -> {
                boolean abort=args.length==11&&"--abort".equals(args[10]);
                if((args.length!=10&&!abort)||!"--plan".equals(args[3])||!"--expect-plan-sha256".equals(args[5])
                        ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-writers".equals(args[9]))
                    throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_EXECUTION_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                var result=CrossDatabaseRouteExecution.execute(config,candidate,Paths.get(args[4]),args[6],Paths.get(args[8]),true,abort);
                yield result;
            }
            case REVIEW_BUCKET_EXCHANGE -> {
                if(args.length!=3)throw new IllegalArgumentException("BUCKET_EXCHANGE_REVIEW_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                yield BucketExchange.review(config,candidate);
            }
            case APPLY_BUCKET_EXCHANGE -> {
                boolean abort=args.length==11&&"--abort".equals(args[10]);
                if((args.length!=10&&!abort)||!"--review-sha256".equals(args[3])||!"--operation".equals(args[5])
                        ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-readers-writers".equals(args[9]))
                    throw new IllegalArgumentException("BUCKET_EXCHANGE_APPLY_ARGS_INVALID");
                var operation=UUID.fromString(args[6]);
                if(!operation.toString().equals(args[6]))throw new IllegalArgumentException("BUCKET_EXCHANGE_APPLY_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                var result=BucketExchange.execute(config,candidate,Paths.get(args[8]),operation,args[4],true,abort);
                yield result;
            }
            case REVIEW_BUCKET_EXPANSION -> {
                if(args.length!=3)throw new IllegalArgumentException("BUCKET_EXPANSION_REVIEW_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                yield BucketExpansion.review(config,candidate);
            }
            case APPLY_BUCKET_EXPANSION -> {
                boolean abort=args.length==11&&"--abort".equals(args[10]);
                if((args.length!=10&&!abort)||!"--review-sha256".equals(args[3])||!"--operation".equals(args[5])
                        ||!"--state-directory".equals(args[7])||!"--confirm-offline-exclusive-readers-writers".equals(args[9]))
                    throw new IllegalArgumentException("BUCKET_EXPANSION_APPLY_ARGS_INVALID");
                var operation=UUID.fromString(args[6]);
                if(!operation.toString().equals(args[6]))throw new IllegalArgumentException("BUCKET_EXPANSION_APPLY_ARGS_INVALID");
                var candidate=PipelineConfig.load(Paths.get(args[2]));
                var result=BucketExpansion.execute(config,candidate,Paths.get(args[8]),operation,args[4],true,abort);
                yield result;
            }
            case PRODUCT_LAYOUT, JDBC_LAYOUT, JDBC_OWNERSHIP ->
                    migrateTarget(command, config, args);
            case REVIEW_SOURCE_DDL, APPLY_SOURCE_DDL -> sourceDdl(command, config, args);
        };
    }

    private static JdbcTargetMaintenance.OfflinePlanArguments offlinePlanArguments(Command command) {
        var plans = JdbcTargets.requireMaintenance(command.product()).offlinePlanArguments();
        if (plans == null) throw new IllegalStateException("JDBC_TARGET_MAINTENANCE_COMMAND_UNSUPPORTED");
        return plans;
    }

    private static Object sourceDdl(Command command, PipelineConfig config, String[] args) throws Exception {
        long generation = Long.parseLong(args[2]);
        return command.operation() == Operation.APPLY_SOURCE_DDL
                ? SourceDdlRecovery.approveForAction(config, command.approvalAction(), generation, args[3], args[4], () -> {})
                : SourceDdlRecovery.reviewForAction(config, command.approvalAction(), generation);
    }

    private static Object migrateTarget(Command command, PipelineConfig config, String[] args) throws Exception {
        boolean ownershipMigration = command.operation() == Operation.JDBC_OWNERSHIP;
        String errorPrefix = command.errorPrefix();
        int confirmation = ownershipMigration ? 4 : 3;
        if (args.length <= confirmation || !args[confirmation].equals("--confirm-offline"))
            throw new IllegalArgumentException(errorPrefix + "_CONFIRM_OFFLINE_REQUIRED");
        var peers = new ArrayList<TargetMigrationJournals.Subscription>();
        String rollback = null;
        for (int i = confirmation + 1; i < args.length;) {
            if ("--peer".equals(args[i]) && i + 2 < args.length) {
                peers.add(new TargetMigrationJournals.Subscription(PipelineConfig.load(Paths.get(args[i + 1])), args[i + 2]));
                i += 3;
            } else if ("--rollback".equals(args[i]) && rollback == null && i + 1 < args.length) {
                rollback = args[i + 1];
                i += 2;
            } else {
                throw new IllegalArgumentException(errorPrefix + "_ARGS_INVALID");
            }
        }
        return switch (command.operation()) {
            case PRODUCT_LAYOUT -> ProductTargetObjectMigrations.migrate(command.product(), errorPrefix, config, args[2], rollback, peers);
            case JDBC_OWNERSHIP -> JdbcTargetReceiptMigration.migrateOwnership(errorPrefix, command.ownershipErrorPrefix(), config, args[2], args[3], rollback, peers);
            case JDBC_LAYOUT -> JdbcTargetReceiptMigration.migrate(errorPrefix, config, args[2], rollback, peers);
            default -> throw new IllegalArgumentException("JDBC_TARGET_MAINTENANCE_COMMAND_INVALID");
        };
    }

    private static Descriptor load() {
        try (var data = JdbcMaintenanceCommands.class.getResourceAsStream("/META-INF/rivomesh/jdbc-maintenance-v1.json")) {
            if (data == null) throw new IllegalStateException("JDBC_MAINTENANCE_V1_CATALOG_MISSING");
            return Codec.JSON.readValue(data, Descriptor.class);
        } catch (IOException invalid) {
            throw new IllegalStateException("JDBC_MAINTENANCE_V1_CATALOG_INVALID", invalid);
        }
    }

    private static Map<String, Command> commands() {
        var commands = new HashMap<String, Command>();
        for (var command : V1.commands()) {
            if (!command.name().matches("[a-z][a-z0-9-]{1,63}") || command.operation() == null
                    || commands.putIfAbsent(command.name(), command) != null)
                throw new IllegalStateException("JDBC_MAINTENANCE_V1_CATALOG_INVALID");
        }
        return Map.copyOf(commands);
    }
}
