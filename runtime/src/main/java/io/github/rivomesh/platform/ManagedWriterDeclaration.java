package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.JournalWriterAssignment;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.*;

/** A managed writer's placement fields are immutable through ordinary configuration operations. */
record ManagedWriterDeclaration(String assignment,String node,String journalUrl,String namespace,boolean splitStoreHandoff,
                                String storeProduct) {
    private static final ObjectMapper YAML=new ObjectMapper(new YAMLFactory());

    static ManagedWriterDeclaration read(String yaml)throws Exception{
        JsonNode document=YAML.readTree(yaml);
        if(!PipelineConfig.hasCurrentFormat(document))return null;
        JsonNode journal=document.path("journal"),mode=journal.path("managedWriter"),assignment=journal.path("writerAssignment");
        JsonNode split=journal.path("splitStoreHandoff");
        if(!mode.isMissingNode()&&!mode.isBoolean()||!split.isMissingNode()&&!split.isBoolean())
            throw new TaskService.Conflict("MANAGED_WRITER_DECLARATION_INVALID");
        if(assignment.isMissingNode()||assignment.isNull()){
            if(mode.asBoolean())throw new TaskService.Conflict("MANAGED_WRITER_DECLARATION_INVALID");
            return null;
        }
        if(!mode.asBoolean())throw new TaskService.Conflict("WRITER_ASSIGNMENT_STANDALONE_REQUIRED");
        String node=document.path("nodeId").textValue(),url=journal.path("url").textValue();
        String namespace=journal.has("namespace")?journal.path("namespace").asText(""):JdbcJournal.DEFAULT_NAMESPACE;
        String product=journal.path("product").asText(JournalStores.defaultProduct());
        var profile=JournalStores.connectionProfile(product);
        boolean v1Default=JournalStores.defaultProduct().equals(product);
        var workspace=profile==null&&v1Default ? JdbcWorkspaces.profile(product) : null;
        String endpointPrefix=profile!=null ? profile.endpointPrefix()
                : workspace==null ? null : workspace.endpointPrefix();
        if(profile==null&&endpointPrefix!=null&&endpointPrefix.endsWith("//"))
            endpointPrefix=endpointPrefix.substring(0,endpointPrefix.length()-2);
        if(!JournalWriterAssignment.validId(assignment.textValue())||node==null||!node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                ||url==null||endpointPrefix==null||!url.startsWith(endpointPrefix)||!namespace.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")
                ||!"EXTERNAL".equals(journal.path("mode").textValue())
                ||!(v1Default||JournalStores.supportsWriterAssignment(product)
                        &&JournalStores.supportsExternalConnection(product)))
            throw new TaskService.Conflict("MANAGED_WRITER_DECLARATION_INVALID");
        return new ManagedWriterDeclaration(assignment.textValue(),node,url,namespace,split.asBoolean(),product);
    }

    JournalStoreProvider writerStore(){return JournalStores.require(storeProduct);}

    boolean colocatedWith(JdbcControlStore control){
        var profile=JournalStores.connectionProfile(storeProduct);
        return profile!=null&&control.sharesJournalEndpoint(profile.driver(),journalUrl);
    }

    @FunctionalInterface
    interface JournalOperation<T> { T apply(Connection journal)throws Exception; }

    <T> T journalTransaction(String yaml,JournalOperation<T> operation)throws Exception{
        return journalTransaction(yaml, System::getenv, operation);
    }

    <T> T journalTransaction(String yaml, java.util.function.Function<String,String> environment,
                             JournalOperation<T> operation) throws Exception {
        if(!splitStoreHandoff||!equals(read(yaml)))throw new TaskService.Conflict("HANDOFF_SPLIT_PROFILE_INVALID");
        var settings=PipelineConfig.readExternalHandoffJournal(yaml, environment);
        if(!storeProduct.equals(settings.productId()))throw new TaskService.Conflict("HANDOFF_SPLIT_PROFILE_INVALID");
        var transport=writerStore().connectionProfile();
        if(transport==null)throw new TaskService.Conflict("HANDOFF_SPLIT_JOURNAL_UNAVAILABLE");
        try(Connection journal=JdbcConnections.open(transport.driver(),transport.probeUrl(journalUrl),settings.username,settings.password)){
            journal.setAutoCommit(false);
            T result=operation.apply(journal);
            journal.commit();
            return result;
        }catch(SQLException failure){
            String state=failure.getSQLState();
            if(state!=null&&(state.startsWith("08")||Set.of("57P01","57P02","57P03").contains(state)))
                throw new TaskService.Conflict("HANDOFF_SPLIT_JOURNAL_UNAVAILABLE");
            throw failure;
        }
    }

    void requireOwner(String owner){
        if(!node.equals(owner))throw new TaskService.Conflict("MANAGED_WRITER_OWNER_REQUIRED");
    }
    static String successorYaml(String active,String expectedOriginal,String candidate,String nextAssignment)throws Exception{
        ManagedWriterDeclaration original=read(active);
        if(original==null||!JournalWriterAssignment.validId(nextAssignment)||original.assignment.equals(nextAssignment)
                ||Objects.equals(expectedOriginal,candidate))throw new TaskService.Conflict("HANDOFF_MANAGED_PLACEMENT_INVALID");
        original.requireOwner(expectedOriginal);
        ObjectNode document=(ObjectNode)YAML.readTree(active);
        document.put("nodeId",candidate);
        ((ObjectNode)document.get("journal")).put("writerAssignment",nextAssignment);
        String successor=YAML.writeValueAsString(document);
        read(successor).requireOwner(candidate);
        return successor;
    }
    static List<String> subscriptions(String yaml)throws Exception{
        JsonNode targets=YAML.readTree(yaml).path("targets");
        Set<String> subscribers=new TreeSet<>();
        if(!targets.isArray()||targets.isEmpty())throw new TaskService.Conflict("HANDOFF_RECIPIENT_CONFIGURATION_CHANGED");
        for(JsonNode target:targets){
            String id=target.path("id").textValue();
            if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||!subscribers.add(id))
                throw new TaskService.Conflict("HANDOFF_RECIPIENT_CONFIGURATION_CHANGED");
        }
        return List.copyOf(subscribers);
    }
    static void requireUnchanged(String before,String after)throws Exception{
        if(!Objects.equals(read(before),read(after)))throw new TaskService.Conflict("MANAGED_WRITER_PLACEMENT_IMMUTABLE");
    }
}
