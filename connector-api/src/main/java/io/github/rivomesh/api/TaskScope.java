package io.github.rivomesh.api;

import java.util.List;
import java.util.Set;

/** Task facts used by providers for admission. This is independent of the persisted task format. */
public final class TaskScope {
    private TaskScope() {}

    public enum Mode { SNAPSHOT_AND_INCREMENTAL, SNAPSHOT_ONLY, INCREMENTAL_ONLY }

    /** Declarative admission for an installed target. Host and provider runtime checks still apply. */
    public record Pairing(Set<String> sourceProducts, Set<Mode> modes, Set<String> externalJournalProducts) {
        public Pairing {
            sourceProducts = Set.copyOf(sourceProducts);
            modes = Set.copyOf(modes);
            externalJournalProducts = Set.copyOf(externalJournalProducts);
            if (sourceProducts.isEmpty() || modes.isEmpty()
                    || sourceProducts.stream().anyMatch(product -> !validProduct(product))
                    || externalJournalProducts.stream().anyMatch(product -> !validProduct(product)))
                throw new IllegalArgumentException("TARGET_PAIRING_INVALID");
        }

        public boolean supports(Target target) {
            return sourceProducts.contains(target.sourceProduct()) && modes.contains(target.mode());
        }

        public boolean supportsJournal(String mode, String product) {
            return "LOCAL".equals(mode) || "EXTERNAL".equals(mode) && product != null
                    && externalJournalProducts.contains(product);
        }

        private static boolean validProduct(String product) {
            return product.matches("[A-Z][A-Z0-9_]{0,63}");
        }
    }

    public record Source(boolean snapshotOnly, int maximumRows, long healthCheckMillis,
                         List<String> databases, List<Target> targets) {}

    public record Target(String product, String engine, String sourceProduct, Mode mode,
                         boolean downgradeBusinessUnique, boolean reuseBusinessStructure,
                         boolean explicitTablesOnly, Integer routeCount, boolean shardedRoute,
                         boolean postgresExistingForeignKeys, boolean managedJournal,
                         boolean mysqlVariant, boolean materialized, boolean gaussFamily,
                         boolean postgresMpp, boolean messaging, boolean nativeSnapshot, boolean fileSnapshot,
                         boolean stateful, boolean providedJdbc) {
        public Target(String product, String engine, String sourceProduct, Mode mode,
                      boolean downgradeBusinessUnique, boolean reuseBusinessStructure,
                      boolean explicitTablesOnly, Integer routeCount, boolean shardedRoute,
                      boolean postgresExistingForeignKeys, boolean managedJournal,
                      boolean mysqlVariant, boolean materialized, boolean gaussFamily,
                      boolean postgresMpp, boolean messaging, boolean nativeSnapshot, boolean fileSnapshot,
                      boolean stateful) {
            this(product, engine, sourceProduct, mode, downgradeBusinessUnique, reuseBusinessStructure,
                    explicitTablesOnly, routeCount, shardedRoute, postgresExistingForeignKeys, managedJournal,
                    mysqlVariant, materialized, gaussFamily, postgresMpp, messaging, nativeSnapshot, fileSnapshot,
                    stateful, false);
        }

        public Target(String product, String engine, String sourceProduct, Mode mode,
                      boolean downgradeBusinessUnique, boolean reuseBusinessStructure,
                      boolean explicitTablesOnly, Integer routeCount, boolean shardedRoute,
                      boolean postgresExistingForeignKeys, boolean managedJournal,
                      boolean mysqlVariant, boolean materialized, boolean gaussFamily,
                      boolean postgresMpp, boolean messaging, boolean nativeSnapshot, boolean fileSnapshot) {
            this(product, engine, sourceProduct, mode, downgradeBusinessUnique, reuseBusinessStructure,
                    explicitTablesOnly, routeCount, shardedRoute, postgresExistingForeignKeys, managedJournal,
                    mysqlVariant, materialized, gaussFamily, postgresMpp, messaging, nativeSnapshot, fileSnapshot, false, false);
        }

        public boolean hasCustomRoutes() {
            return explicitTablesOnly || routeCount != null && routeCount > 0;
        }
    }
}
