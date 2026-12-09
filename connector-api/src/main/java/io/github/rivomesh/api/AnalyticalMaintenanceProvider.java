package io.github.rivomesh.api;

/** Offline analytical operations with journal fencing supplied by the host. */
public interface AnalyticalMaintenanceProvider extends AnalyticalOperations {
    record Route(String namespace, String table) {}

    record Target(TaskScope.Target scope, Settings settings, boolean extensionProfile, Route route) {}

    interface Context {
        String targetId();
        boolean singleTargetLocalJournal();
        Target target(String missing, String unsupported);

        <T> T withDataCut(String errorPrefix, boolean allowMaintenance, String maintenanceRequired,
                          DataInspection<T> inspection) throws Exception;
    }

    @FunctionalInterface
    interface DataInspection<T> {
        T inspect(DataCut cut) throws Exception;
    }

    interface DataCut {
        Settings settings();
        String generation();
        long sequence();
        String progress();
        String receiptIdentity();
        boolean maintenanceActive();
        void verify();
        void requireInactive();
        String checkpoint(String format, String nativeIdentity);
        String originalCheckpoint(String format, String nativeIdentity, String intentDigest);
        void changeMaintenance(String intentDigest, boolean reserve) throws Exception;
    }

    Object runMaintenance(String operation, String[] arguments, Context context) throws Exception;

    default long receiptRenameMillis(Settings settings) { return 0; }
}
