package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConfigurationDocumentsTest {
    @Test void portableYamlUsesTaskScopedEnvironmentReferencesAndDropsTheLocalPath() throws Exception {
        var task=PlatformTest.task("orders");
        task.targets.getFirst().url="jdbc:postgresql://gaussdb:5432/test";
        task.databases=List.of("secret_sales");
        task.targets.getFirst().mappings=Map.of("secret_sales","orders");
        task.journal.mode="LOCAL";
        task.journal.url=null;
        task.journal.username=null;
        task.journal.path="/private/execution-node/orders";
        JsonNode original=Model.JSON.valueToTree(task);
        var redacted=new ConfigurationDocuments().redact(original,"orders","revision");

        String yaml=ConfigurationDocuments.portableYaml(redacted,"orders");
        assertFalse(yaml.contains("source-secret"));
        assertFalse(yaml.contains("target-secret"));
        assertFalse(yaml.contains("$rivomeshSecret"));
        assertFalse(yaml.contains("/private/execution-node"));
        assertNotEquals(yaml,ConfigurationDocuments.portableYaml(redacted,"another-task"));
        var document=new ObjectMapper(new YAMLFactory()).readTree(yaml);
        String source=document.path("source").path("password").textValue();
        String target=document.path("targets").get(0).path("password").textValue();
        var environment=Map.of(source.substring(2,source.length()-1),"replacement-source",
                target.substring(2,target.length()-1),"replacement-target");
        var grants=Map.of("orders",List.copyOf(environment.keySet()));
        assertEquals(environment.keySet(),WorkerSecretReferences.permitted(yaml,grants));
        var imported=TaskDefinition.parse(yaml,Path.of("."),Path.of("new-state"),null,environment::get);
        assertEquals(PipelineConfig.FORMAT_VERSION,imported.pipeline.formatVersion);
        assertEquals("replacement-source",imported.pipeline.source.password);
        assertEquals("replacement-target",imported.pipeline.targets.getFirst().password);
        assertEquals(Map.of("secret_sales","orders"),imported.pipeline.targets.getFirst().mappings);
        assertEquals(Path.of("new-state","journals","orders").toAbsolutePath(),imported.pipeline.localDirectory());
    }

    @Test void portableYamlRefusesInlineCredentialsInFieldsAndArrayEntries() throws Exception {
        var document=Model.JSON.createObjectNode().put("formatVersion",1);
        document.put("url","jdbc:postgresql://localhost/demo?%70assword=embedded-secret");
        var redacted=new ConfigurationDocuments().redact(document,"orders","revision");
        assertEquals("CONFIG_EXPORT_INLINE_CREDENTIALS",
                assertThrows(TaskService.Conflict.class,()->ConfigurationDocuments.portableYaml(redacted,"orders")).getMessage());
        document.remove("url");
        document.putArray("endpoints").add("amqp://user:embedded-secret@localhost");
        assertEquals("CONFIG_EXPORT_INLINE_CREDENTIALS",
                assertThrows(TaskService.Conflict.class,()->ConfigurationDocuments.portableYaml(document,"orders")).getMessage());
    }

    @Test void encodedJdbcCredentialsAndOptionsNeverAppearInEditorResponses()throws Exception{
        ConfigurationDocuments documents=new ConfigurationDocuments();for(String connection:new String[]{"jdbc:postgresql://host/db?%70assword=private-value","jdbc:mysql://host/db?password2=private-value","jdbc:postgresql://host/db?sslpassword=private-value","jdbc:mysql://host/db?trustCertificateKeyStorePassword=private-value","useUnicode=true&%70assword=private-value","jdbc:postgresql://user:private-value@host/db"}){ObjectNode input=Model.JSON.createObjectNode();input.put("url",connection);JsonNode redacted=documents.redact(input,"task","revision");assertFalse(redacted.toString().contains("private-value"));assertEquals(input,documents.restore(redacted,input,"task","revision"));}
        ObjectNode input=Model.JSON.createObjectNode();input.put("url","jdbc:postgresql://host/db?sslmode=verify-full");assertEquals(input,documents.redact(input,"task","revision"));
    }
    @Test void oldReferencesAndMovingCredentialsBetweenTargetsAreRejected()throws Exception{
        ConfigurationDocuments documents=new ConfigurationDocuments();JsonNode input=Model.JSON.readTree("{\"targets\":[{\"id\":\"a\",\"password\":\"private-a\"},{\"id\":\"b\",\"password\":\"private-b\"}]}");JsonNode redacted=documents.redact(input,"task","revision");assertThrows(TaskService.Conflict.class,()->documents.restore(redacted,input,"task","new-revision"));ObjectNode changed=redacted.deepCopy();changed.withArray("targets").set(0,redacted.path("targets").get(1));assertThrows(TaskService.Conflict.class,()->documents.restore(changed,input,"task","revision"));
    }
}
