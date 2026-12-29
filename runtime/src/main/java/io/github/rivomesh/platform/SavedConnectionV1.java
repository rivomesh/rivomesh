package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.platform.ConnectionRegistry.Definition;

import java.io.IOException;
import java.util.Objects;
import java.util.Set;

/** Reads and writes the saved connection format independently of its encrypted storage. */
final class SavedConnectionV1 {
    private static final Set<String> LEGACY_SOURCE_MEMBERS_FIELDS = DatabaseSources.legacySourceMembersFields();

    private SavedConnectionV1() {}

    static String encodeCluster(Definition definition) throws IOException {
        return encode(definition.withWorkspaceAccess(null));
    }

    static String encode(Definition definition) throws IOException {
        var document = Model.JSON.valueToTree(definition);
        String membersField = DatabaseSources.savedSourceMembersField(definition.product());
        for (var role : document.path("roles")) {
            if (!(role instanceof ObjectNode fields)) continue;
            var members = fields.remove("sourceMembers");
            if (membersField != null && members != null) fields.set(membersField, members);
            var options = fields.remove("messageOptions");
            if (options instanceof ObjectNode messageOptions) fields.setAll(messageOptions);
        }
        return Model.JSON.writeValueAsString(document);
    }

    static Definition decode(String id, String documentJson) throws IOException {
        var document = Model.JSON.readTree(documentJson);
        var product = document.path("product").asText();
        String membersField = DatabaseSources.savedSourceMembersField(product);
        var profile = BrokerMessageBindings.savedOptions(product);
        var providerOption = BrokerMessageBindings.savedProviderOption(product);
        var legacy = MessageConnectorV1.source(product);
        for (var role : document.path("roles")) {
            if (!(role instanceof ObjectNode fields)) continue;
            // Never silently change an existing login when reading a record from an older node.
            for (String field : java.util.List.of("username", "credential")) {
                var override = fields.remove(field);
                if (override != null && !override.isNull() && !override.equals(document.get(field)))
                    throw new IOException("CONNECTION_IDENTITY_MIGRATION_REQUIRED");
            }
            if (membersField != null) {
                var members = fields.remove(membersField);
                if (members != null) fields.set("sourceMembers", members);
            }
            // Older records serialized unused member fields as null for every product and role.
            for (String legacyField : LEGACY_SOURCE_MEMBERS_FIELDS) {
                if (fields.path(legacyField).isNull()) fields.remove(legacyField);
            }
            var options = Model.JSON.createObjectNode();
            var formerLegacy = fields.remove("legacyStream");
            for (String group : MessageConnectorV1.sourceGroups()) {
                var stored = fields.remove(group);
                if (stored == null || stored.isNull()) continue;
                if (legacy == null || !legacy.group().equals(group) || formerLegacy != null)
                    throw new IOException("CONNECTION_STORAGE_INVALID");
                options.set(group, stored);
            }
            if (legacy != null && formerLegacy != null && !formerLegacy.isNull())
                options.set(legacy.group(), formerLegacy);
            for (String group : BrokerMessageBindings.savedOptionGroups()) {
                var stored = fields.remove(group);
                if (stored == null || stored.isNull()) continue;
                if (profile == null || !profile.group().equals(group) || !(stored instanceof ObjectNode saved))
                    throw new IOException("CONNECTION_STORAGE_INVALID");
                profile.fields().forEach((name, rule) -> {
                    if (rule.showNull() && !saved.has(name)) saved.putNull(name);
                    else if (!rule.showNull() && saved.has(name) && saved.get(name).isNull()) saved.remove(name);
                });
                options.set(group, saved);
            }
            var trust = fields.remove("tlsTrustCertsFilePath");
            if (trust != null) {
                if (!("PULSAR".equals(product) || io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(product)) || !trust.isTextual()) throw new IOException("CONNECTION_STORAGE_INVALID");
                options.set("tlsTrustCertsFilePath", trust);
            }
            for (String option : BrokerMessageBindings.savedProviderOptionFields()) {
                var stored = fields.remove(option);
                if (stored == null || stored.isNull()) continue;
                if (providerOption == null || !providerOption.field().equals(option) || !stored.isTextual())
                    throw new IOException("CONNECTION_STORAGE_INVALID");
                options.set(option, stored);
            }
            fields.set("messageOptions", options);
        }
        var definition = Model.JSON.treeToValue(document, Definition.class);
        if (!Objects.equals(id, definition.id())) throw new IOException("CONNECTION_STORAGE_INVALID");
        return definition;
    }
}
