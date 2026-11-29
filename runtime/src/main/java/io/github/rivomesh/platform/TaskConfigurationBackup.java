package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

final class TaskConfigurationBackup {
    private static final int MAX_YAML_BYTES = 512 * 1024;
    private static final String TYPE = "RIVOMESH_TASK_CONFIGURATION";
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private TaskConfigurationBackup() {}

    static Map<String, Object> create(String task, String yaml, String key) {
        checkSize(yaml);
        return Map.of("formatVersion", 1, "type", TYPE, "taskId", task,
                "encryptedYaml", cipher(key).seal(task, yaml));
    }

    static JsonNode open(String task, JsonNode archive, String key) throws IOException {
        if (!archive.isObject() || archive.size() != 4 || !archive.path("formatVersion").isIntegralNumber()
                || !archive.path("formatVersion").canConvertToInt() || archive.path("formatVersion").intValue() != 1 || !TYPE.equals(archive.path("type").textValue())
                || !task.equals(archive.path("taskId").textValue()) || !archive.path("encryptedYaml").isTextual()) {
            throw new IllegalArgumentException("CONFIG_BACKUP_INVALID");
        }
        String envelope = archive.get("encryptedYaml").textValue();
        if (envelope.length() > (MAX_YAML_BYTES + 28) * 4 / 3 + 8) {
            throw new IllegalArgumentException("CONFIG_BACKUP_TOO_LARGE");
        }
        String yaml;
        try {
            yaml = cipher(key).open(task, envelope);
        } catch (TaskService.Conflict invalid) {
            throw new TaskService.Conflict("CONFIG_BACKUP_AUTHENTICATION_FAILED");
        }
        checkSize(yaml);
        JsonNode document = YAML.readTree(yaml);
        if (document == null || !document.isObject()) throw new IllegalArgumentException("CONFIG_BACKUP_INVALID");
        ConfigurationDocuments.validate(document);
        return document;
    }

    private static void checkSize(String yaml) {
        if (yaml.getBytes(StandardCharsets.UTF_8).length > MAX_YAML_BYTES) {
            throw new IllegalArgumentException("CONFIG_BACKUP_TOO_LARGE");
        }
    }

    private static ControlCipher cipher(String key) {
        try {
            return new ControlCipher(key, "portable-backup", "task-configuration");
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("CONFIG_BACKUP_KEY_INVALID");
        }
    }
}
