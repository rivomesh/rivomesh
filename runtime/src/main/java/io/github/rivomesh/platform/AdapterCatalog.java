package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.BrokerMessageBindings;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.NativeSnapshotV1;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.api.SnapshotFileProvider;

import java.util.*;

/** Availability is explicit; planned connectors are never selectable as working adapters. */
public final class AdapterCatalog {
    private AdapterCatalog() {}
    public static List<Map<String,String>> entries() {
        List<Map<String,String>> rows=new ArrayList<>();
        new TreeMap<>(RelationalCapabilityCatalog.ENTRIES).forEach((product, evidence) -> {
            for (var item : evidence) {
                var profiles = item.profiles() == null ? List.<Profile>of() : item.profiles();
                item.addEvidence(add(rows, product, item.role(), item.status(), item.note(), item.noteZh(), profiles));
            }
        });
        for (String product : JdbcWorkspaces.products()) {
            if (!io.github.rivomesh.cdc.JdbcTargets.external(product)) addJdbcWorkspace(rows, product, Role.SINK);
        }
        addBrokerProfiles(rows, false);
        for (String product : MessageConnectorV1.providerCatalogProducts()) addMessageProfile(rows, product);
        addBrokerProfiles(rows, true);
        for (String product : JdbcWorkspaces.products()) addJdbcWorkspace(rows, product, Role.SOURCE);
        for (String product : NativeSnapshots.legacyProducts()) addNativeSnapshot(rows, product);
        for (String product : SnapshotFiles.legacyProducts()) addFileSnapshot(rows, product);
        for (String product : AnalyticalCapabilityCatalog.products()) addAnalyticalCompatibility(rows, product);
        for (String product : CatalogSnapshots.catalogProducts()) addCatalogSnapshot(rows, product);
        for (String product : StatefulTargets.legacyProducts()) addDataWorkspace(rows, product);
        for (var profile : EndpointJdbcCatalog.profiles()) {
            var row = add(rows, profile.product(), Role.SOURCE, Status.PLANNED, profile.sourceNote(), profile.sourceNoteZh());
            row.put("connectionSetup", profile.sqlStatus());
            row.put("sqlWorkspace", profile.sqlStatus());
        }
        for (var connector : MessageConnectors.entries()) {
            String product = connector.profile().product();
            if (BrokerMessageBindings.target(product)) continue;
            if (MessageConnectors.externalProduct(product)) {
                if (rows.stream().anyMatch(row -> product.equals(row.get("id")) && "SINK".equals(row.get("role"))))
                    throw new IllegalStateException("MESSAGE_CONNECTOR_PRODUCT_RESERVED " + product);
                add(rows,product,Role.SINK,connector.problem()==null ? Status.AVAILABLE : Status.PLANNED,
                        "Configured provider profile " + connector.profile().profile() + ". Confirmed message delivery.",
                        "已装配档案 " + connector.profile().profile() + "，按消息确认回执推进。");
            }
            for (var row : rows) if (product.equals(row.get("id"))) {
                row.put("name",connector.profile().name());
                row.put("category","MESSAGING");
                if (connector.logoUrl()!=null) row.put("logo",connector.logoUrl());
            }
        }
        for (var connector : io.github.rivomesh.cdc.JdbcTargets.entries()) {
            String product = connector.profile().product();
            if (!io.github.rivomesh.cdc.JdbcTargets.external(product)) continue;
            if (rows.stream().anyMatch(row -> product.equals(row.get("id")) && "SINK".equals(row.get("role"))))
                throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
            var workspace = JdbcWorkspaces.find(product);
            var evidence = connector.problem() == null && workspace != null ? workspace.jdbcCatalogEvidence(Role.SINK) : null;
            var row = evidence == null
                    ? add(rows, product, Role.SINK, connector.problem() == null ? Status.AVAILABLE : Status.PLANNED,
                            "Configured transactional JDBC profile " + connector.profile().id() + ".",
                            "已装配事务型 JDBC 档案 " + connector.profile().id() + "。")
                    : add(rows, product, Role.SINK, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
            row.put("name", connector.profile().name());
            row.put("category", "RELATIONAL");
            var operations = workspace == null ? null : workspace.operations(Role.SINK);
            if (operations != null) operational(row, operations.workspace(), operations.journal());
            if (connector.logoUrl() != null) {
                for (var role : rows) if (product.equals(role.get("id"))) role.putIfAbsent("logo", connector.logoUrl());
            }
        }
        for (String product : CatalogSnapshots.catalogProducts()) {
            if (io.github.rivomesh.cdc.AnalyticalTargets.legacy(product))
                addAnalyticalTarget(rows, product, io.github.rivomesh.cdc.AnalyticalTargets.find(product));
        }
        for (var connector : io.github.rivomesh.cdc.AnalyticalTargets.entries()) {
            if (connector.external()) addAnalyticalTarget(rows, connector.profile().product(), connector);
        }
        for (var connector : SnapshotFiles.entries()) {
            String product = connector.profile().product();
            if (!SnapshotFiles.legacy(product)) addFileSnapshot(rows, product);
        }
        for (var connector : NativeSnapshots.entries()) {
            String product = connector.profile().product();
            if (rows.stream().noneMatch(row -> product.equals(row.get("id")))) addNativeSnapshot(rows, product);
        }
        for (String product : new TreeSet<>(StatefulTargets.entries())) {
            if (StatefulTargets.external(product)) addExternalStatefulTarget(rows, product);
        }
        for (String product : MessageSources.entries()) addExternalMessageSource(rows, product);
        for (String product : DatabaseSources.externalNativeProducts()) addExternalDatabaseSource(rows, product);
        for (var product : new TreeSet<>(JournalStores.entries().keySet())) {
            if (!providedJournal(product)) continue;
            var profile = JournalStores.require(product).profile();
            var row = add(rows, product, Role.JOURNAL, Status.AVAILABLE,
                    "External journal profile " + profile.id() + ".",
                    "外部日志档案 " + profile.id() + "。");
            row.put("category", "RELATIONAL");
            row.putAll(JdbcWorkspaces.brand(product));
            row.put("connectionSetup", Status.AVAILABLE.name());
            row.put("taskJournal", Status.AVAILABLE.name());
            row.put("journalConnection", Status.AVAILABLE.name());
            row.put("externalJournal", Status.AVAILABLE.name());
        }
        for (var row : rows) {
            String product = row.get("id");
            if ("SINK".equals(row.get("role")) && NativeSnapshots.supports(product)
                    && !row.containsKey("snapshotPeer")) continue;
            String problem = InstalledProductRoles.problem(product, row.get("role"));
            if (problem == null) continue;
            row.put("status", Status.PLANNED.name());
            row.put("providerProblem", problem);
            row.put("note", "Install the product provider on the controller and execution node, then restart.");
            row.put("noteZh", "请在控制器和执行节点安装对应的产品连接器并重启。");
            for (String field : List.of("connectionSetup", "sqlWorkspace", "taskJournal", "journalConnection"))
                row.remove(field);
        }
        return rows;
    }

    static boolean providedJournal(String product) {
        return JournalStores.externalProduct(product) && PipelineConfig.externalJournalProduct(product);
    }

    private static Object registeredProvider(String product, Map<String, String> role) {
        return role.containsKey("providerProblem") ? null
                : InstalledProductRoles.catalogProvider(product, role.get("role"), role.containsKey("snapshotPeer"));
    }

    static ConnectionFormProfile connectionForm(String product, List<Map<String, String>> roles) {
        for (var role : roles) {
            var provider = registeredProvider(product, role);
            if (provider == null) continue;
            var profile = ConnectionFormProfile.read(provider, product);
            if (profile != null) return profile;
        }
        // SQL-only products have no source or sink role from which to load a form.
        if (roles.stream().anyMatch(role -> "SQL".equals(role.get("role")) && !role.containsKey("providerProblem"))) {
            var workspace = JdbcWorkspaces.find(product);
            if (workspace != null) {
                var profile = ConnectionFormProfile.read(workspace, product);
                if (profile != null) return profile;
            }
        }
        return ConnectionFormProfile.DEFAULT;
    }

    static ConnectorProductDetails productDetails(String product, List<Map<String, String>> roles) {
        for (var role : roles) {
            var provider = registeredProvider(product, role);
            if (provider != null) {
                var details = ConnectorProductDetails.read(provider, product);
                if (details != null) return details;
            }
        }
        return null;
    }

    static List<Map<String, Object>> consoleEntries() {
        return entries().stream().map(row -> {
            Map<String, Object> view = new LinkedHashMap<>(row);
            String productId = row.get("id");
            Object registeredProvider = registeredProvider(productId, row);
            view.put("registered", registeredProvider != null);
            if (registeredProvider != null && "SOURCE".equals(row.get("role"))) {
                var nativeTargets=io.github.rivomesh.cdc.JdbcTargetPairings.nativeTargets(productId);
                if (!nativeTargets.isEmpty()) view.put("nativeFidelityTargets",nativeTargets);
            }
            var routes = ReplicationDirectory.routes(registeredProvider, productId, Role.valueOf(row.get("role")));
            if (!routes.isEmpty()) {
                view.put("replicationProfiles", routes);
                view.put("workspaceFeatures", WorkspaceReadAccess.catalogFeatures(productId));
                if ("SOURCE".equals(row.get("role")) && registeredProvider instanceof io.github.rivomesh.api.CaptureProvider capture) {
                    var factories=capture.captureFactories();
                    var selectable=routes.stream().map(io.github.rivomesh.api.ReplicationProfile::routeId)
                            .filter(factories::containsKey).toList();
                    if (!selectable.isEmpty()) view.put("selectableCaptureRoutes",selectable);
                    CapturePolicy.preferred(routes,selectable).ifPresent(id -> view.put("preferredCaptureRoute",id));
                }
                view.put("replicationReview", ReplicationEvidence.describe(productId,row.get("role"),row.get("status"),routes));
            }
            if (registeredProvider != null) {
                var details = ConnectorProductDetails.read(registeredProvider, productId);
                if (details != null) view.put("productDetails", details);
            }
            var catalog = catalogSnapshot(productId);
            if (!catalog.isEmpty() && !row.containsKey("providerProblem")) view.put("catalogSnapshot", catalog);
            var jdbcWorkspace = JdbcWorkspaces.find(row.get("id"));
            if (jdbcWorkspace != null && !row.containsKey("providerProblem")) {
                if (jdbcWorkspace.jdbcConnectionProfile() != null) view.put("jdbcWorkspace", jdbcWorkspace.jdbcConnectionProfile());
                if (jdbcWorkspace.jdbcConsoleText() != null) view.put("jdbcConsoleText", jdbcWorkspace.jdbcConsoleText());
                if (jdbcWorkspace.legacyRelationalPeer() != null) view.put("legacyRelationalPeer", jdbcWorkspace.legacyRelationalPeer());
            }
            if ("SINK".equals(row.get("role"))) {
                var jdbc = io.github.rivomesh.cdc.JdbcTargets.find(row.get("id"));
                if (jdbc != null) view.put("jdbcConnector", io.github.rivomesh.cdc.JdbcTargets.describe(jdbc));
                var connector = io.github.rivomesh.cdc.AnalyticalTargets.find(row.get("id"));
                if (connector != null) view.put("analyticalConnector", io.github.rivomesh.cdc.AnalyticalTargets.describe(connector));
                if (!row.containsKey("providerProblem") && StatefulTargets.external(row.get("id"))) {
                    var workspace = DataWorkspaces.find(row.get("id"));
                    var profile = workspace == null ? null : workspace.consoleProfile();
                    view.put("statefulTarget", StatefulTargets.describe(row.get("id")));
                    if (profile != null && profile.hints() != null)
                        view.put("dataWorkspaceUi", Map.of("hints", profile.hints(), "errorPrefix", row.get("id")));
                }
            }
            if (row.containsKey("snapshotPeer") && "SOURCE".equals(row.get("role"))) {
                String product = row.get("id");
                var legacy = NativeSnapshotV1.product(product);
                var provider = row.containsKey("providerProblem") ? null : NativeSnapshots.require(product);
                var brand = provider == null ? null : provider.consoleBrand();
                Map<String, Object> snapshot = new LinkedHashMap<>();
                snapshot.put("name", brand != null ? brand.name() : legacy != null ? legacy.name() : product);
                if (brand != null) {
                    snapshot.put("category", brand.category());
                    snapshot.put("dataWorkspaceButton", brand.dataWorkspaceButton());
                } else if (legacy != null) snapshot.put("category", legacy.category());
                String website = brand != null ? brand.website() : legacy != null ? legacy.website() : null;
                if (website != null && website.startsWith("https://")) snapshot.put("website", website);
                snapshot.put("legacy", legacy != null);
                if (legacy != null && legacy.logoFile() != null)
                    snapshot.put("logoPath", "/brand/connections/" + legacy.logoFile());
                if (legacy != null && legacy.option() != null) snapshot.put("legacyOption", legacy.option());
                if (provider != null) {
                    snapshot.put("integerOptions", provider.integerTargetOptions());
                    var logo = NativeSnapshots.logoUrl(product);
                    if (logo != null) snapshot.put("logo", logo);
                    var hints = provider.consoleHints();
                    if (hints != null) {
                        var ui = new LinkedHashMap<String,Object>();
                        ui.put("hints",hints);
                        ui.put("errorPrefix",provider.profile().errorPrefix());
                        var examples = provider.workspaceExamples().stream().limit(8).toList();
                        if (!examples.isEmpty()) ui.put("examples",examples);
                        view.put("nativeSnapshotUi",ui);
                    }
                }
                view.put("nativeSnapshot", snapshot);
            }
            if ("SOURCE".equals(row.get("role"))) {
                String product = row.get("id");
                var sourceProvider=DatabaseSources.find(product);
                if(sourceProvider!=null && sourceProvider.publishedChangeProtocol()!=null && !row.containsKey("providerProblem"))
                    view.put("changeProtocol",sourceProvider.publishedChangeProtocol());
                if (DatabaseSources.transactionalOutbox(product) && !row.containsKey("providerProblem"))
                    view.put("changeProtocol", "TRANSACTIONAL_OUTBOX_V1");
                if(io.github.rivomesh.api.PublishedAppendFeed.find(product)!=null && !row.containsKey("providerProblem")){
                    view.put("changeProtocol",io.github.rivomesh.api.PublishedAppendFeed.PROTOCOL);
                    view.put("noteZh",row.get("noteZh")+io.github.rivomesh.api.PublishedAppendFeed.NOTEZH);
                    view.put("note",row.get("note")+io.github.rivomesh.api.PublishedAppendFeed.NOTE);
                }
                var captureWizard = DatabaseSources.captureWizard(product);
                if (captureWizard != null) view.put("jdbcCaptureWizard", captureWizard);
                var objects = DatabaseSources.objectScope(product);
                if (objects != null) view.put("sourceObjectScope", objects);
                var legacyTargets = DatabaseSources.legacyWizardTargets(product);
                if (legacyTargets != null) view.put("legacyWizardTargets", legacyTargets);
                if (MessageSources.external(product))
                    view.put("messageSource", MessageSources.describe(product));
                if (NativeDataWorkspace.externalSource(product) || DatabaseSources.externalConfigured(product))
                    view.put("databaseSource", databaseSource(product));
                var dataWorkspace = DataWorkspaces.find(row.get("id"));
                if (dataWorkspace != null && dataWorkspace.consoleProfile() != null) {
                    var profile = dataWorkspace.consoleProfile();
                    if (!StatefulTargets.projectedSource(row.get("id")) && !DatabaseSources.externalNative(product))
                        view.put("dataSnapshot", Map.of("peer", profile.peer(), "sourceChanges", profile.sourceChanges(),
                                "targetNamespacePattern", profile.targetNamespacePattern()));
                    if (profile.hints() != null)
                        view.put("dataWorkspaceUi", Map.of("hints", profile.hints(), "errorPrefix", row.get("id")));
                }
                if (registeredProvider != null) {
                    var protocol = view.get("changeProtocol");
                    var compatible=DatabaseSources.compatibleSnapshot(product);
                    if (!routes.isEmpty()) {
                        view.put("sourceCapture",ReplicationDirectory.captureLabel(routes,
                                protocol == null ? null : protocol.toString(),
                                compatible != null ? compatible.captureLabel() :
                                registeredProvider instanceof io.github.rivomesh.api.CaptureProvider cp ? cp.capturePresentationKey() : null));
                    } else if (protocol != null) view.put("sourceCapture",protocol);
                    else view.putIfAbsent("sourceCapture","SNAPSHOT_ONLY");
                } else view.remove("sourceCapture");
                var file = SnapshotFiles.find(row.get("id"));
                if (file != null && file.problem() == null && file.provider().consoleHints() != null)
                    view.put("fileSnapshotUi", Map.of("hints", file.provider().consoleHints(),
                            "errorPrefix", file.profile().product()));
            }
            return view;
        }).toList();
    }

    static Map<String, Object> catalogSnapshot(String product) {
        var provider = CatalogSnapshots.find(product);
        var profile = CatalogSnapshots.connectionProfile(product);
        if (provider == null || profile == null) return Map.of();
        var brand = CatalogSnapshots.brand(product);
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("product", product);
        view.put("name", brand.getOrDefault("name", product));
        view.put("browseProfile", profile.browseProfile());
        view.put("endpointPrefix", profile.endpointPrefix());
        view.put("endpointPrefixes", profile.endpointPrefixes());
        view.put("connectionEndpointIsOrigin", profile.httpWorkspace());
        view.put("snapshotTarget", CatalogSnapshots.hasCatalogTargetProfile(product));
        if (CatalogSnapshots.external(product)) view.put("external", true);
        var syntax = provider.workspaceSyntax();
        if (syntax != null) {
            view.put("workspaceSyntax", syntax.identifierStyle());
            view.put("identifierQuote", syntax.identifierQuote());
            if (syntax.sourceTableTypePattern() != null) view.put("sourceTableTypePattern", syntax.sourceTableTypePattern());
        }
        var sections = provider.catalogSections();
        if (!sections.isEmpty()) view.put("catalogSections", sections);
        view.put("errorPrefix", product);
        var hints = provider.consoleHints();
        if (hints != null) view.put("hints", hints);
        return view;
    }

    private static void addMessageProfile(List<Map<String,String>> rows, String product) {
        var source = MessageSources.find(product);
        var sink = MessageConnectors.find(product);
        addMessageEvidence(rows, product, Role.SINK, sink != null && sink.problem() == null,
                sink == null ? null : sink.provider().catalogEvidence());
        addMessageEvidence(rows, product, Role.SOURCE, source != null,
                source == null ? null : source.catalogEvidence());
    }

    private static void addMessageEvidence(List<Map<String,String>> rows, String product, Role role,
                                           boolean installed, io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence evidence) {
        if (evidence == null) {
            add(rows, product, role, installed ? Status.AVAILABLE : Status.PLANNED, "", "");
            return;
        }
        add(rows, product, role, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles())
                .put("verificationScope", "LOCAL_MULTI_CONTAINER");
    }

    private static void addDataWorkspace(List<Map<String,String>> rows, String product) {
        var workspace = DataWorkspaces.find(product);
        for (var role : List.of(Role.SOURCE, Role.SINK)) {
            var evidence = workspace == null ? null : workspace.catalogEvidence(role);
            if (evidence == null) {
                var status = workspace == null ? Status.PLANNED : Status.AVAILABLE;
                add(rows, product, role, status,
                        workspace == null ? "" : "Native data connector installed.",
                        workspace == null ? "" : "已安装原生数据连接器。");
                continue;
            }
            var row = add(rows, product, role, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
            var profile = workspace.consoleProfile();
            if (profile != null) {
                row.put("category", profile.category());
                row.put("name", profile.name());
                String logo = DataWorkspaces.logoUrl(product);
                if (logo != null) row.put("logo", logo);
            }
            nativeSnapshotOperations(row, evidence.status());
            row.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        }
    }

    static Map<String, Object> databaseSource(String product) {
        var jdbc = JdbcWorkspaces.find(product);
        if (DatabaseSources.externalConfigured(product) && jdbc != null && jdbc.jdbcConnectionProfile() != null) {
            var profile = jdbc.jdbcConnectionProfile();
            return Map.of("name", profile.name(), "category", "RELATIONAL", "configuredJdbc", true,
                    "available", InstalledProductRoles.problem(product, "SOURCE") == null,
                    "sourceChanges", !jdbc.snapshotOnlySource(),
                    "hints", Map.of("endpointExample", profile.endpointExample(), "endpointPrefixes", List.of(profile.endpointPrefix())));
        }
        var workspace = DataWorkspaces.find(product);
        var profile = workspace == null ? null : workspace.consoleProfile();
        var description = new LinkedHashMap<String, Object>();
        description.put("name", profile == null || profile.name() == null ? product : profile.name());
        description.put("category", profile == null || profile.category() == null ? "NOSQL" : profile.category());
        description.put("available", InstalledProductRoles.problem(product, "SOURCE") == null);
        if (profile != null) {
            description.put("sourceChanges", profile.sourceChanges());
            if (profile.peer() != null) description.put("peer", profile.peer());
            if (profile.hints() != null) description.put("hints", profile.hints());
        }
        String logo = DataWorkspaces.logoUrl(product);
        if (logo != null) description.put("logo", logo);
        return Map.copyOf(description);
    }

    private static void addExternalDatabaseSource(List<Map<String, String>> rows, String product) {
        if (rows.stream().anyMatch(row -> product.equals(row.get("id")) && "SOURCE".equals(row.get("role"))))
            throw new IllegalStateException("DATABASE_SOURCE_PRODUCT_RESERVED " + product);
        var workspace = DataWorkspaces.find(product);
        var evidence = workspace == null ? null : workspace.catalogEvidence(Role.SOURCE);
        var row = evidence == null
                ? add(rows, product, Role.SOURCE, Status.AVAILABLE,
                        "Native database source connector installed.", "已安装原生数据库采集连接器。")
                : add(rows, product, Role.SOURCE, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
        var view = databaseSource(product);
        row.put("name", (String) view.get("name"));
        row.put("category", (String) view.get("category"));
        if (view.get("logo") instanceof String logo) row.put("logo", logo);
        row.put("taskJournal", Status.AVAILABLE.name());
        if (workspace != null) {
            row.put("connectionSetup", Status.AVAILABLE.name());
            row.put("sqlWorkspace", Status.AVAILABLE.name());
        }
    }

    private static void addExternalMessageSource(List<Map<String, String>> rows, String product) {
        if (rows.stream().anyMatch(row -> product.equals(row.get("id")) && "SOURCE".equals(row.get("role"))))
            throw new IllegalStateException("MESSAGE_SOURCE_PRODUCT_RESERVED " + product);
        var profile = MessageSources.describe(product);
        var evidence = MessageSources.find(product).catalogEvidence();
        var row = evidence == null
                ? add(rows, product, Role.SOURCE, Status.AVAILABLE,
                        "Native message source connector installed.", "已安装原生消息采集连接器。")
                : add(rows, product, Role.SOURCE, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
        row.put("name", (String) profile.get("name"));
        row.put("category", "MESSAGING");
        if (profile.get("logo") instanceof String logo && !logo.isEmpty()) row.put("logo", logo);
        row.put("taskJournal", Status.AVAILABLE.name());
        row.put("connectionSetup", Status.AVAILABLE.name());
    }

    private static void addExternalStatefulTarget(List<Map<String, String>> rows, String product) {
        if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
            throw new IllegalStateException("STATEFUL_TARGET_PRODUCT_RESERVED " + product);
        var workspace = DataWorkspaces.find(product);
        var evidence = workspace == null ? null : workspace.catalogEvidence(Role.SINK);
        var row = evidence == null
                ? add(rows, product, Role.SINK, Status.AVAILABLE,
                        "Native stateful target connector installed.", "已安装原生数据目标连接器。")
                : add(rows, product, Role.SINK, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
        var profile = workspace == null ? null : workspace.consoleProfile();
        row.put("name", profile == null ? product : profile.name());
        row.put("category", profile == null ? "NOSQL" : profile.category());
        String logo = DataWorkspaces.logoUrl(product);
        if (logo != null) row.put("logo", logo);
        row.put("connectionSetup", Status.AVAILABLE.name());
        if (workspace != null) row.put("sqlWorkspace", Status.AVAILABLE.name());
    }

    private static void addFileSnapshot(List<Map<String,String>> rows, String product) {
        if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
            throw new IllegalStateException("SNAPSHOT_FILE_PRODUCT_RESERVED " + product);
        var connector = SnapshotFiles.find(product);
        for (var role : List.of(Role.SOURCE, Role.SINK)) {
            var providerRole = SnapshotFileProvider.Role.valueOf(role.name());
            var status = connector == null ? Status.PLANNED : Status.valueOf(MountedFileWorkspace.status(connector, providerRole));
            var evidence = connector == null ? null : connector.provider().catalogEvidence(providerRole);
            String profile = connector == null ? product : connector.profile().id();
            var row = add(rows, product, role, status,
                    evidence == null ? "Mounted file full snapshots using " + profile + "." : evidence.note(),
                    evidence == null ? "通过 " + profile + " 同步挂载目录中的文件，仅全量。" : evidence.noteZh(),
                    evidence == null ? List.of() : evidence.profiles());
            row.put("category", "LAKEHOUSE");
            if (connector != null) {
                row.put("name", connector.profile().name());
                if (connector.logoUrl() != null) row.put("logo", connector.logoUrl());
            }
            if (status != Status.PLANNED) nativeSnapshotOperations(row, status);
        }
    }

    private static void addNativeSnapshot(List<Map<String,String>> rows, String product) {
        var provider = NativeSnapshotWorkspace.available(product) ? NativeSnapshots.require(product) : null;
        for (var role : List.of(Role.SOURCE, Role.SINK)) {
            Map<String,String> row;
            var evidence = provider == null ? null : provider.catalogEvidence(role);
            if (provider == null || role == Role.SINK && !provider.supportsSink()) {
                row = add(rows, product, role, Status.PLANNED, "", "");
            } else if (evidence == null) {
                row = add(rows, product, role, Status.AVAILABLE, "Native snapshot profile " + provider.profile().id() + ".",
                        "原生全量档案 " + provider.profile().id() + "。");
                if (NativeSnapshots.legacy(product)) nativeSnapshotOperations(row, Status.AVAILABLE);
            } else {
                row = add(rows, product, role, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
                if (evidence.status() != Status.PLANNED) nativeSnapshotOperations(row, evidence.status());
            }
            if (role == Role.SOURCE && provider != null && provider.changeProtocol()!=null)
                row.put("changeProtocol",provider.changeProtocol());
            if (role == Role.SINK && provider != null && provider.sinkChangeProtocol()!=null)
                row.put("sinkChangeProtocol",provider.sinkChangeProtocol());
            if (role == Role.SINK && "KEYED_PUBLICATION_V1".equals(row.get("sinkChangeProtocol"))) {
                row.merge("note"," Incremental inserts, updates and deletes require full images and an exclusive replica. Replay is idempotent. DDL and TRUNCATE stop delivery.",String::concat);
                row.merge("noteZh"," 增量支持新增、更新和删除，要求完整行镜像和独占目标，支持幂等回放。DDL 和 TRUNCATE 停止投递。",String::concat);
            }
            var snapshotPeer = NativeSnapshots.peerProduct(product, role);
            if (snapshotPeer != null) row.put("snapshotPeer", snapshotPeer);
        }
    }

    private static void nativeSnapshotOperations(Map<String,String> row, Status status) {
        operational(row, status, null);
        row.put("taskJournal", status.name());
        row.put("journalConnection", status.name());
    }

    private static void addAnalyticalCompatibility(List<Map<String,String>> rows, String product) {
        for (var declaration : AnalyticalCapabilityCatalog.rows(product)) {
            var row = new LinkedHashMap<>(declaration);
            row.put("connectorSpiVersion", Integer.toString(ConnectorProtocol.SPI.version()));
            String problem = InstalledProductRoles.problem(product, row.get("role"));
            if (problem != null) {
                row.put("status", Status.PLANNED.name());
                row.put("providerProblem", problem);
                row.remove("sourcePositionVersion");
                row.remove("targetReceiptVersion");
                for (String key : List.of("connectionSetup", "sqlWorkspace", "taskJournal", "externalJournal", "journalConnection",
                        "rebuildMode", "failureReceiptReview")) {
                    if (row.containsKey(key)) row.put(key, "UNAVAILABLE");
                }
            }
            rows.add(row);
        }
    }

    private static void addCatalogSnapshot(List<Map<String, String>> rows, String product) {
        var provider = CatalogSnapshots.find(product);
        var brand = CatalogSnapshots.brand(product);
        for (var role : List.of(Role.SOURCE, Role.SINK)) {
            if (role == Role.SINK && !CatalogSnapshots.hasCatalogTargetProfile(product)) continue;
            var evidence = provider == null ? null : provider.catalogEvidence(role);
            var row = evidence == null
                    ? add(rows, product, role, provider == null ? Status.PLANNED : Status.AVAILABLE, "", "")
                    : add(rows, product, role, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
            row.putAll(brand);
            if (evidence != null && evidence.status() != Status.PLANNED) {
                if (CatalogSnapshots.hasCatalogTargetProfile(product)) nativeSnapshotOperations(row, evidence.status());
                if(role==Role.SINK && CatalogSnapshots.find(product) instanceof io.github.rivomesh.api.CatalogSnapshotProvider.Target sink
                        && sink.sinkChangeProtocol()!=null)row.put("sinkChangeProtocol",sink.sinkChangeProtocol());
                row.put("verificationScope", "LOCAL_MULTI_CONTAINER");
            }
        }
    }

    private static void addAnalyticalTarget(List<Map<String,String>> rows, String product,
                                             io.github.rivomesh.cdc.AnalyticalTargets.Entry connector) {
        boolean legacy = io.github.rivomesh.cdc.AnalyticalTargets.legacy(product);
        if (rows.stream().anyMatch(row -> product.equals(row.get("id")) && (!legacy || "SINK".equals(row.get("role")))))
            throw new IllegalStateException("ANALYTICAL_TARGET_PRODUCT_RESERVED " + product);
        var evidence = connector == null || connector.problem() != null ? null : connector.provider().catalogEvidence();
        var row = evidence == null
                ? add(rows, product, Role.SINK, connector == null || connector.problem() != null ? Status.PLANNED : Status.AVAILABLE,
                        connector == null ? "" : "Configured native analytical profile " + connector.profile().id() + ".",
                        connector == null ? "" : "已装配原生分析目标档案 " + connector.profile().id() + "。")
                : add(rows, product, Role.SINK, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
        if (connector != null) {
            row.put("name", connector.profile().name());
            row.put("category", "ANALYTICAL");
            if (connector.logoUrl() != null) row.put("logo", connector.logoUrl());
        }
        row.putAll(CatalogSnapshots.brand(product));
        if (evidence != null && legacy)
            operational(row, Status.VERIFIED, null);
    }

    private static void operational(Map<String,String> row, Status workspace, Status externalJournal) {
        row.put("connectionSetup", workspace == Status.VERIFIED ? Status.VERIFIED.name() : Status.AVAILABLE.name());
        row.put("sqlWorkspace", workspace.name());
        row.put("taskJournal", (externalJournal == null ? Status.AVAILABLE : externalJournal).name());
        row.put("externalJournal", externalJournal == null ? "UNSUPPORTED" : externalJournal.name());
        if (externalJournal != null) row.put("journalConnection", externalJournal.name());
    }

    private static void addBrokerProfiles(List<Map<String, String>> rows, boolean afterProviderProfiles) {
        for (var entry : BrokerCapabilityCatalog.entries()) {
            if (entry.afterProviderProfiles() != afterProviderProfiles) continue;
            var profiles = entry.profiles().stream()
                    .map(profile -> new Profile(profile.version(), profile.topology(), List.of(Mode.INCREMENTAL))).toList();
            var row = add(rows, entry.product(), entry.role(), Status.VERIFIED, entry.note(), entry.noteZh(), profiles);
            row.put("verificationScope", "LOCAL_MULTI_CONTAINER");
            if (entry.receiptReview() != null) row.put("failureReceiptReview", entry.receiptReview());
            if (entry.gapNotification() != null) row.put("gapNotification", entry.gapNotification());
            if (entry.transportSecurity() != null) row.put("transportSecurity", entry.transportSecurity());
        }
    }
    private static Map<String,String> add(List<Map<String,String>> rows,String id,Role role,Status status,String note,String noteZh) {
        return add(rows, id, role, status, note, noteZh, List.of());
    }

    private static Map<String,String> add(List<Map<String,String>> rows,String id,Role role,Status status,
                                          String note,String noteZh,List<Profile> profiles) {
        var capability=new ConnectorCapability(id,role,status,note,profiles);
        Map<String,String> row=new LinkedHashMap<>();
        row.put("id",capability.product());
        row.put("role",capability.role().name());
        row.put("status",capability.status().name());
        row.put("note",capability.evidence());
        row.put("noteZh",noteZh);
        row.put("connectorSpiVersion",Integer.toString(ConnectorProtocol.SPI.version()));
        if (role == Role.SOURCE && capability.profiles().stream()
                .anyMatch(profile -> profile.modes().contains(Mode.INCREMENTAL)))
            row.put("sourceCapture", "CDC");
        if(!capability.profiles().isEmpty()){
            row.put("nativeProfiles",String.join("; ",capability.profiles().stream()
                    .map(profile->profile.version()+" / "+profile.topology()+" / "+String.join(",",
                            profile.modes().stream().map(Enum::name).toList())).toList()));
        }
        if(capability.status()!=Status.PLANNED && role!=Role.JOURNAL){
            var protocol=capability.role()==Role.SOURCE?ConnectorProtocol.SOURCE_POSITION:ConnectorProtocol.TARGET_RECEIPT;
            row.put(capability.role()==Role.SOURCE?"sourcePositionVersion":"targetReceiptVersion",Integer.toString(protocol.version()));
        }
        if(role==Role.SINK){
            boolean reviewedSql=JdbcWorkspaces.reviewedTransactions(id)||io.github.rivomesh.cdc.JdbcTargets.legacyRecoveryReceipts(id);
            row.put("transactionSkip",reviewedSql?"REVIEWED_LOCAL_TRANSACTION":"UNAVAILABLE");
            row.put("transactionCompensation",reviewedSql?"REVIEWED_BEFORE_IMAGES":"UNAVAILABLE");
            row.put("rebuildMode",status==Status.PLANNED?"UNAVAILABLE":"MANUAL_NEW_BASELINE");
            row.put("failureReceiptReview",MessageConnectorV1.retainedReview(id) ? "NATIVE_BROKER_PRECEDING_COMMIT"
                    : io.github.rivomesh.cdc.AnalyticalTargets.legacy(id)
                        && io.github.rivomesh.cdc.AnalyticalTargets.find(id) != null
                        && io.github.rivomesh.cdc.AnalyticalTargets.supportsReceiptReview(io.github.rivomesh.cdc.AnalyticalTargets.find(id))
                        ? "NATIVE_MATERIALIZED_PRECEDING_COMMIT" : "UNAVAILABLE");
            row.put("gapNotification","UNAVAILABLE");
        }
        rows.add(row);
        return row;
    }

    private static void addJdbcWorkspace(List<Map<String, String>> rows, String product, Role role) {
        var provider = JdbcWorkspaces.find(product);
        var evidence = provider == null ? null : provider.jdbcCatalogEvidence(role);
        if (evidence == null && (provider != null || !JdbcWorkspaces.legacy(product))) return;
        var row = evidence == null ? add(rows, product, role, Status.PLANNED, "", "")
                : add(rows, product, role, evidence.status(), evidence.note(), evidence.noteZh(), evidence.profiles());
        row.put("category", "RELATIONAL");
        row.putAll(JdbcWorkspaces.brand(product));
        var operations = provider == null ? null : provider.operations(role);
        if (operations != null)
            operational(row, Status.valueOf(operations.workspace().name()), operations.journal() == null ? null : Status.valueOf(operations.journal().name()));
        else if (role == Role.SOURCE && provider != null && provider.sqlRoleStatus() != null)
            operational(row, Status.valueOf(provider.sqlRoleStatus().name()), null);
    }

}
