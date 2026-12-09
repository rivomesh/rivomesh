package io.github.rivomesh;

import io.github.rivomesh.api.EmbeddedStorage;

import io.github.rivomesh.platform.ManagedWorkerLifetime;

import java.nio.file.Paths;
import java.util.TimeZone;

public final class Main {
    private Main() {}
    public static void main(String[] args) throws Exception {
        io.github.rivomesh.cdc.MessageConnectors.entries();
        io.github.rivomesh.cdc.MessageSources.initialize();
        io.github.rivomesh.cdc.JdbcTargets.entries();
        io.github.rivomesh.cdc.AnalyticalTargets.entries();
        io.github.rivomesh.cdc.JournalStores.entries();
        io.github.rivomesh.cdc.StatefulTargets.entries();
        io.github.rivomesh.cdc.NativeSnapshots.entries();
        io.github.rivomesh.cdc.HistoricalStarts.initialize();
        ManagedWorkerLifetime.monitorController();
        io.github.rivomesh.platform.JvmTelemetry.startManagedWorkerSampler();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        var storage = EmbeddedStorage.installed();
        if (storage != null) storage.configureProcess();
        if (args.length == 2) {
            var probe = io.github.rivomesh.cdc.DatabaseSources.fileProbe(args[0]);
            if (probe != null) {
                var context = new io.github.rivomesh.api.DatabaseSourceProvider.Context(null, null, 0,
                        java.util.List.of(), java.util.Map.of(), JdbcConnections::open, value -> Config.env(value, System::getenv));
                System.out.println(Model.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(
                        probe.probe().inspect(Paths.get(args[1]), context)));
                return;
            }
        }
        if(args.length==3&&args[0].equals("recover-access")){io.github.rivomesh.platform.TaskService.recoverAccess(io.github.rivomesh.platform.PlatformConfig.load(Paths.get(args[1])),args[2]);System.out.println("ACCESS_RECOVERED_OFFLINE_NO_WORKERS_STARTED");return;}
        if (args.length == 3 && args[0].equals("recover-ratis-access")) {
            var terminal = System.console();
            if (terminal == null) throw new IllegalStateException("RECOVERY_TERMINAL_REQUIRED");
            char[] code = terminal.readPassword("One-time recovery code: ");
            char[] password = terminal.readPassword("New admin password: ");
            char[] confirmation = terminal.readPassword("Repeat new password: ");
            try {
                if (code == null || password == null || !java.util.Arrays.equals(password, confirmation)) {
                    throw new IllegalArgumentException("ACCOUNT_PASSWORD_CONFIRMATION_FAILED");
                }
                var platform = io.github.rivomesh.platform.PlatformConfig.load(Paths.get(args[1]));
                io.github.rivomesh.platform.TaskService.recoverRatisAccess(platform,args[2],new String(code),new String(password));
                System.out.println("ACCESS_RECOVERED_OFFLINE_NO_WORKERS_STARTED");
            } finally {
                for (char[] input : new char[][]{code,password,confirmation}) if (input != null) java.util.Arrays.fill(input,'\0');
            }
            return;
        }
        if (args.length == 5 && args[0].equals("restore-ratis-node-config")) {
            var terminal = System.console();
            if (terminal == null) throw new IllegalStateException("RECOVERY_TERMINAL_REQUIRED");
            char[] key = terminal.readPassword("Backup encryption key: ");
            if (key == null) throw new IllegalArgumentException("CONTROL_KEY_INVALID");
            try {
                var config = io.github.rivomesh.platform.RatisNodeRecoveryBundle.restore(
                        Paths.get(args[1]), new String(key), Paths.get(args[2]), Paths.get(args[3]), Paths.get(args[4]));
                System.out.println("RATIS_NODE_CONFIGURATION_RESTORED " + config);
            } finally {
                java.util.Arrays.fill(key, '\0');
            }
            return;
        }
        if (args.length > 0 && args[0].startsWith("ratis-data-")) {
            io.github.rivomesh.platform.RatisDataArchiveCommand.execute(args);
            return;
        }
        if(args.length>=2&&!args[0].equals("serve")&&!args[0].equals("agent")){PipelineMain.execute(args);return;}
        if (args.length == 2 && (args[0].equals("serve")||args[0].equals("agent"))) {
            io.github.rivomesh.platform.PlatformConfig platform = io.github.rivomesh.platform.PlatformConfig.load(Paths.get(args[1]));
            if(args[0].equals("agent")&&(platform.cluster==null||platform.cluster.role!=io.github.rivomesh.platform.ClusterConfig.Role.AGENT))throw new IllegalArgumentException("AGENT_ROLE_REQUIRED");
            System.out.println("RIVOMESH_PLATFORM_START mode=" + args[0]);
            try (io.github.rivomesh.platform.TaskService tasks = new io.github.rivomesh.platform.TaskService(platform);
                 io.github.rivomesh.platform.ConsoleServer server = new io.github.rivomesh.platform.ConsoleServer(platform,tasks)) {
                java.util.concurrent.CountDownLatch shutdown = new java.util.concurrent.CountDownLatch(1);
                Thread hook = new Thread(() -> {
                    server.close();
                    try { tasks.close(); }
                    catch (Exception e) { System.err.println("平台停止未完成: " + e.getClass().getSimpleName()); }
                    finally { shutdown.countDown(); }
                },"platform-shutdown");
                Runtime.getRuntime().addShutdownHook(hook);server.start();
                System.out.println("Rivomesh "+(platform.cluster!=null&&platform.cluster.role==io.github.rivomesh.platform.ClusterConfig.Role.AGENT?"Agent probes":"console")+": http://"+platform.bind+":"+server.port());
                try { shutdown.await(); }
                finally { try { Runtime.getRuntime().removeShutdownHook(hook); } catch (IllegalStateException ignored) { /* shutdown */ } }
            }
            return;
        }
        System.err.println("用法: java -jar rivomesh-app.jar <run|status|check> pipeline.yml | <serve|agent> platform.yml");
        System.exit(2);
    }
}
