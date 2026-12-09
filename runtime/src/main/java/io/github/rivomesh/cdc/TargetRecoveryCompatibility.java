package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.AnalyticalMaintenanceProvider;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Compatibility for legacy receipt commands and durable maintenance holds. */
public final class TargetRecoveryCompatibility {
    public record Profile(String product, String receiptReviewCommand, String maintenanceCode) {
        public Map<String, Object> inspectReceipt(PipelineConfig config, String targetId, long errorGeneration)
                throws Exception {
            var target = config.targets.stream().filter(item -> targetId.equals(item.id)).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(product + "_RECOVERY_TARGET_UNKNOWN"));
            if (!product.equals(target.productId()))
                throw new IllegalArgumentException(product + "_RECOVERY_TARGET_UNSUPPORTED");
            return DestinationReceiptReview.inspect(config, targetId, errorGeneration);
        }
    }

    public record MaintenanceCommand(String name, String product, String operation, boolean prettyPrint) {
        public Object execute(PipelineConfig config, String[] args) throws Exception {
            if ("RECEIPT_MIGRATION".equals(operation)) {
                String prefix = product + "_RECEIPT_MIGRATION";
                if (args.length < 4 || !args[3].equals("--confirm-offline"))
                    throw new IllegalArgumentException(prefix + "_CONFIRM_OFFLINE_REQUIRED");
                if (args.length != 4 && (args.length != 6 || !args[4].equals("--rollback")))
                    throw new IllegalArgumentException(prefix + "_ARGS_INVALID");
                return AnalyticalReceiptMigration.migrate(config, args[2], product, args.length == 6 ? args[5] : null);
            }
            if (!(AnalyticalTargets.require(product).provider() instanceof AnalyticalMaintenanceProvider provider))
                throw new IllegalArgumentException(product + "_RECOVERY_PROVIDER_UNSUPPORTED");
            var context = AnalyticalReceiptMigration.context(config, args.length > 2 ? args[2] : "", product);
            return provider.runMaintenance(operation, args, context);
        }
    }

    private record Descriptor(String legacyMaintenanceProduct, Profile[] profiles,
                              MaintenanceCommand[] maintenanceCommands, List<String> maintenanceUsage) {}

    private record Catalog(Map<String, Profile> commands, Map<String, Profile> products,
                           String legacyMaintenanceCode, Map<String, MaintenanceCommand> maintenanceCommands,
                           String maintenanceUsage) {}

    private static final Catalog CATALOG = load();

    private TargetRecoveryCompatibility() {}

    public static Profile receiptReview(String command) {
        return CATALOG.commands().get(command);
    }

    public static MaintenanceCommand maintenanceCommand(String command) {
        return CATALOG.maintenanceCommands().get(command);
    }

    public static String maintenanceUsage() {
        return CATALOG.maintenanceUsage();
    }

    public static boolean matchesError(String code) {
        return code != null && (CATALOG.maintenanceCommands().values().stream()
                .anyMatch(command -> matchesPrefix(code, command.product()))
                || AnalyticalTargets.entries().stream().anyMatch(entry -> matchesPrefix(code, entry.profile().product())));
    }

    private static boolean matchesPrefix(String code, String product) {
        return code.startsWith(product + "_") && code.substring(product.length() + 1).matches("[A-Z_]{3,100}");
    }

    static String maintenanceCode(String product) {
        var profile = CATALOG.products().get(product);
        if (profile == null) throw new IllegalArgumentException("TARGET_DATA_MAINTENANCE_PROFILE_UNSUPPORTED");
        return profile.maintenanceCode();
    }

    static String activeMaintenanceCode(Object storedCode) {
        if (storedCode instanceof String code) {
            for (var profile : CATALOG.products().values()) {
                String prefix = profile.maintenanceCode() + "_";
                if (code.startsWith(prefix) && code.substring(prefix.length()).matches("[a-f0-9]{64}"))
                    return prefix + "ACTIVE";
            }
        }
        // Older status producers may only supply the state of the hold.
        return CATALOG.legacyMaintenanceCode() + "_ACTIVE";
    }

    private static Catalog load() {
        try (var resource = TargetRecoveryCompatibility.class.getResourceAsStream(
                "/META-INF/rivomesh/target-recovery-v1.json")) {
            if (resource == null) throw new IllegalStateException("TARGET_RECOVERY_V1_CATALOG_MISSING");
            var descriptor = Codec.JSON.readValue(resource, Descriptor.class);
            var products = new HashMap<String, Profile>();
            var commands = new HashMap<String, Profile>();
            for (var profile : descriptor.profiles()) {
                if (!MessageConnectors.productId(profile.product())
                        || !profile.receiptReviewCommand().matches("review-[a-z0-9-]+")
                        || !profile.maintenanceCode().matches("[A-Z][A-Z0-9_]*")
                        || products.putIfAbsent(profile.product(), profile) != null
                        || commands.putIfAbsent(profile.receiptReviewCommand(), profile) != null)
                    throw new IllegalStateException("TARGET_RECOVERY_V1_CATALOG_INVALID");
            }
            var legacy = products.get(descriptor.legacyMaintenanceProduct());
            if (legacy == null) throw new IllegalStateException("TARGET_RECOVERY_V1_CATALOG_INVALID");
            var maintenance = new HashMap<String, MaintenanceCommand>();
            for (var command : descriptor.maintenanceCommands()) {
                if (!command.name().matches("[a-z][a-z0-9-]{3,63}")
                        || !MessageConnectors.productId(command.product())
                        || !command.operation().matches("[A-Z_]{3,64}")
                        || maintenance.putIfAbsent(command.name(), command) != null)
                    throw new IllegalStateException("TARGET_RECOVERY_V1_CATALOG_INVALID");
            }
            String usage = String.join("; ", descriptor.maintenanceUsage());
            return new Catalog(Map.copyOf(commands), Map.copyOf(products), legacy.maintenanceCode(),
                    Map.copyOf(maintenance), usage);
        } catch (IOException | NullPointerException invalid) {
            throw new IllegalStateException("TARGET_RECOVERY_V1_CATALOG_INVALID", invalid);
        }
    }
}
