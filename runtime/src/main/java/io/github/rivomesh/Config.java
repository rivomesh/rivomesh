package io.github.rivomesh;

import io.github.rivomesh.cdc.LegacySourceOptionGroups;
import java.util.function.Function;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Config {
    private Config() {}

    public static final class Source {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String type;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String brokerCa;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String connectorKind;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String expectedVersion;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String captureRouteId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public JdbcSource jdbc;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public MessageSource message;
        private final java.util.Map<String, LegacyMessageSource> messageSources = new java.util.LinkedHashMap<>();
        private final java.util.Map<String, JdbcSource> jdbcSources = new java.util.LinkedHashMap<>();
        private final java.util.Map<String, Object> legacyNativeOptions = new java.util.LinkedHashMap<>();

        JdbcSource legacyJdbcSource(String group) { return jdbcSources.get(group); }

        public <T> T legacyNativeOptions(String group, Class<T> type) {
            return type.cast(legacyNativeOptions.get(group));
        }

        public void setLegacyNativeOptions(String group, Object options) {
            var profile = LegacySourceOptionGroups.find(group);
            if (profile == null || !profile.optionsType().isInstance(options))
                throw new IllegalArgumentException("SOURCE_OPTION_INVALID");
            legacyNativeOptions.put(group, options);
        }

        void validateLegacyNativeOptions(String product) {
            legacyNativeOptions.keySet().forEach(group -> {
                var profile = LegacySourceOptionGroups.find(group);
                if (!profile.product().equals(product)) throw new IllegalArgumentException(profile.mismatchedSourceCode());
            });
        }

        void addLegacyNativeIdentity(java.util.Map<String, Object> identity) {
            legacyNativeOptions.forEach((group, options) -> identity.putAll(LegacySourceOptionGroups.find(group)
                    .identity(Model.JSON.valueToTree(options), expectedVersion)));
        }

        private final java.util.Map<String, com.fasterxml.jackson.databind.node.ObjectNode> structuredSourceOptions
                = new java.util.LinkedHashMap<>();

        public com.fasterxml.jackson.databind.node.ObjectNode structuredSourceOptions(String group) {
            return structuredSourceOptions.get(group);
        }

        public com.fasterxml.jackson.databind.node.ObjectNode initializeStructuredSourceOptions(String group) {
            var shape = DatabaseSourceV1.optionShape(group);
            if (shape == null) throw new IllegalArgumentException("SOURCE_OPTION_UNKNOWN");
            return structuredSourceOptions.computeIfAbsent(group, ignored -> shape.defaults().deepCopy());
        }

        private final java.util.Map<String, com.fasterxml.jackson.databind.node.ObjectNode> brokerSourceOptions
                = new java.util.LinkedHashMap<>();

        public com.fasterxml.jackson.databind.node.ObjectNode brokerSourceOptions(String group) {
            return brokerSourceOptions.get(group);
        }

        public java.util.Map<String, LegacyMessageSource> legacyMessageSources() { return java.util.Map.copyOf(messageSources); }

        @com.fasterxml.jackson.annotation.JsonAnyGetter
        public java.util.Map<String, com.fasterxml.jackson.databind.JsonNode> legacySourceDocuments() {
            var documents = new java.util.LinkedHashMap<String, com.fasterxml.jackson.databind.JsonNode>();
            messageSources.forEach((group, settings) -> {
                var profile = io.github.rivomesh.cdc.MessageConnectorV1.sourceGroup(group);
                com.fasterxml.jackson.databind.node.ObjectNode fields = Model.JSON.valueToTree(settings);
                fields.set(profile.consumerOption(), fields.remove("consumer"));
                if (!profile.fallbackEndpoints()) fields.remove("endpoints");
                documents.put(group, fields);
            });
            jdbcSources.forEach((group, settings) -> documents.put(group, Model.JSON.valueToTree(settings)));
            structuredSourceOptions.forEach((group, settings) -> documents.put(group,
                    DatabaseSourceV1.optionShape(group).document(settings)));
            brokerSourceOptions.forEach((group, settings) -> documents.put(group,
                    io.github.rivomesh.cdc.BrokerOptionsV1.sourceDocument(group, settings)));
            legacyNativeOptions.forEach((group, settings) -> documents.put(group, Model.JSON.valueToTree(settings)));
            return documents;
        }

        @com.fasterxml.jackson.annotation.JsonAnySetter
        public void legacySourceOption(String group, com.fasterxml.jackson.databind.JsonNode value) throws java.io.IOException {
            var nativeGroup = LegacySourceOptionGroups.find(group);
            if (nativeGroup != null) {
                if (value != null && !value.isNull()) {
                    nativeGroup.validateDocument(value);
                    setLegacyNativeOptions(group, Model.JSON.treeToValue(value, nativeGroup.optionsType()));
                }
                return;
            }
            if (io.github.rivomesh.cdc.BrokerOptionsV1.sourceGroup(group)) {
                if (value != null && !value.isNull())
                    brokerSourceOptions.put(group, io.github.rivomesh.cdc.BrokerOptionsV1.readSource(group, value));
                return;
            }
            if (DatabaseSourceV1.urlOnlyGroup(group)) {
                if (value != null && !value.isNull()) jdbcSources.put(group, Model.JSON.treeToValue(value, JdbcSource.class));
                return;
            }
            var shape = DatabaseSourceV1.optionShape(group);
            if (shape != null) {
                if (value != null && !value.isNull()) structuredSourceOptions.put(group, shape.read(value));
                return;
            }
            var profile = io.github.rivomesh.cdc.MessageConnectorV1.sourceGroup(group);
            if (profile == null) throw new IllegalArgumentException("SOURCE_OPTION_UNKNOWN");
            if (value == null || value.isNull()) return;
            if (!(value instanceof com.fasterxml.jackson.databind.node.ObjectNode object)
                    || value.has("consumer") || value.has("endpoints") && !profile.fallbackEndpoints())
                throw new IllegalArgumentException(profile.invalidCode());
            var fields = object.deepCopy();
            if (fields.has(profile.consumerOption())) fields.set("consumer", fields.remove(profile.consumerOption()));
            messageSources.put(group, Model.JSON.treeToValue(fields, LegacyMessageSource.class));
        }

        public LegacyMessageSource messageSource(String product) {
            var profile = io.github.rivomesh.cdc.MessageConnectorV1.source(product);
            return profile == null ? null : messageSources.get(profile.group());
        }

        public LegacyMessageSource initializeMessageSource(String product) {
            String group = io.github.rivomesh.cdc.MessageConnectorV1.source(product).group();
            return messageSources.computeIfAbsent(group, ignored -> new LegacyMessageSource());
        }
        private transient Function<String, String> environment = System::getenv;

        void environment(Function<String, String> lookup) { environment = lookup; }
        String resolveVariables(String value) { return env(value, environment); }

        public String host = "127.0.0.1";
        public int port = 3306;
        public String database;
        public String username;
        public String password;
        public String clusterId = "default";
        public String topology = "AUTO";
        public java.util.List<Endpoint> nodes = new java.util.ArrayList<>();
        public long healthCheckMillis = 5000;
        public long binlogIdleTimeoutMillis = 30000;
        public long serverId = 910001;
        public String sslMode = "DISABLED";
        public String jdbcOptions = "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&zeroDateTimeBehavior=EXCEPTION&connectTimeout=10000&socketTimeout=60000";

        public java.util.List<Endpoint> endpoints() {
            return nodes.isEmpty() ? java.util.List.of(new Endpoint(host, port)) : nodes;
        }

    }

    public static final class MessageSource {
        public String url;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public com.fasterxml.jackson.databind.JsonNode options;
    }

    public static final class LegacyMessageSource {
        public String url, stream, consumer;
        public String start = "EARLIEST";
        public java.util.List<String> endpoints = new java.util.ArrayList<>();
    }

    public static final class JdbcSource {
        public String url;
    }

    public static final class Endpoint {
        public String host;
        public int port = 3306;
        public Endpoint() {}
        public Endpoint(String host, int port) { this.host = host; this.port = port; }
        @Override public String toString() { return host + ":" + port; }
    }

    static String env(String value, Function<String,String> environment) {
        if (value == null) return null;
        Matcher matcher = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}").matcher(value);
        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String replacement = environment.apply(matcher.group(1));
            if (replacement == null) throw new IllegalArgumentException("未设置环境变量: " + matcher.group(1));
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return result.toString();
    }
}
