package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.MessageBrowse;
import io.github.rivomesh.api.MessageDirectory;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageSources;

import java.util.List;
import java.util.concurrent.Semaphore;

/** Stateless read-only cursors. Broker credentials and transport options come only from the saved source. */
final class MessageWorkspace {
    private MessageWorkspace() {}
    private static final Semaphore READS = new Semaphore(4);

    static MessageBrowse.Cursor example(String product) {
        return MessageSources.find(product) instanceof MessageBrowse.Factory factory ? factory.example() : null;
    }

    static boolean hasGroupProgress(String product) {
        return MessageSources.find(product) instanceof MessageDirectory.GroupProgress;
    }

    static boolean hasStreamProgress(String product) {
        return MessageSources.find(product) instanceof MessageDirectory.StreamProgress;
    }

    static boolean hasDirectory(String product) {
        return MessageSources.find(directoryProduct(product)) instanceof MessageDirectory;
    }

    static boolean hasDirectory(ConnectionRegistry.Definition source) {
        return MessageSources.find(directoryProduct(source.product())) instanceof MessageDirectory directory
                && directory.directoryEndpoint(source.endpoint());
    }

    // A saved product may use a different provider for its source role.
    // Resolve metadata only. This does not grant cursor or publishing capabilities.
    private static String directoryProduct(String product) {
        return BrokerMessageBindings.connectionSourceProduct(product);
    }

    static boolean streamCatalog(String product) {
        return io.github.rivomesh.cdc.MessageConnectorV1.source(product)!=null
                && !"UNAVAILABLE".equals(ConnectionExplorer.capability(product))
                && (hasStreamProgress(product) || !hasDirectory(product) && example(product)==null);
    }

    static ConnectionExplorer.Page streams(ConnectionRegistry.Definition source, JsonNode input,
            Runnable authorize, ConnectionExplorer explorer, String node) {
        if (!source.roleEnabled(ConnectionRegistry.Role.SOURCE) || source.archivedAt()!=null
                || !streamCatalog(source.product())) throw new SecurityException("FORBIDDEN");
        var cursor=input.path("after");
        if (!input.isObject() || input.size()!=2 || !input.path("revision").isTextual()
                || !(cursor.isNull() || cursor.isTextual())) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        authorize.run();
        if (!READS.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        try {
            var page=explorer.catalog(source,node,new ConnectionExplorer.BrowseSelection(
                    null,null,null,cursor.textValue(),50),ConnectionRegistry.Role.SOURCE);
            authorize.run();
            if (page.kind()!=ConnectionExplorer.Kind.STREAM) throw new SecurityException("FORBIDDEN");
            return page;
        } finally {
            READS.release();
        }
    }

    static MessageDirectory.Page explore(ConnectionRegistry.Definition source, JsonNode input, Runnable authorize) {
        var node=input.path("resource");
        boolean grouped=node.has("consumerGroup");
        String group=node.path("consumerGroup").textValue();
        if (grouped && (group==null || group.isBlank() || group.length()>255
                || group.chars().anyMatch(Character::isISOControl) || !"TOPIC".equals(node.path("kind").textValue())))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        if (!input.isObject() || input.size()!=2 || !input.path("revision").isTextual()
                || !node.isObject() || node.size()!=(grouped ? 4 : 3) || !node.path("kind").isTextual()
                || !node.path("name").isTextual() || !node.path("offset").isInt())
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        MessageDirectory.Request request;
        try {
            request=new MessageDirectory.Request(MessageDirectory.Kind.valueOf(node.path("kind").textValue()),
                    node.path("name").textValue(),node.path("offset").intValue());
        } catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID"); }
        String product=source.product();
        if (hasStreamProgress(product) && (request.kind()!=MessageDirectory.Kind.STREAM
                || !WorkspaceReadAccess.operations(source).contains(WorkspaceReadAccess.GROUP_PROGRESS)))
            throw new SecurityException("FORBIDDEN");
        if (!source.roleEnabled(ConnectionRegistry.Role.SOURCE) || source.archivedAt()!=null
                || !(MessageSources.find(directoryProduct(product)) instanceof MessageDirectory directory))
            throw new SecurityException("FORBIDDEN");
        authorize.run();
        if (!READS.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        try {
            var settings = directorySettings(source,directory);
            MessageDirectory.Page result;
            if (grouped) {
                if (!(directory instanceof MessageDirectory.GroupProgress groups)
                        || !WorkspaceReadAccess.operations(source).contains(WorkspaceReadAccess.GROUP_PROGRESS))
                    throw new SecurityException("FORBIDDEN");
                result=groups.progress(settings,request,group);
            } else result=directory.explore(settings,request);
            authorize.run();
            if (result.items().size()>50) throw new IllegalArgumentException();
            return result;
        } catch (SecurityException | TaskService.Conflict denied) {
            throw denied;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        } catch (Exception unavailable) {
            if (unavailable instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new TaskService.Conflict("MESSAGE_DIRECTORY_"+directoryProblem(unavailable).name());
        } finally {
            READS.release();
        }
    }

    static MessageSourceProvider.Settings publicationSettings(ConnectionRegistry.Definition source) {
        if (!source.roleEnabled(ConnectionRegistry.Role.SOURCE) || source.archivedAt()!=null
                || !(MessageSources.find(directoryProduct(source.product())) instanceof MessageDirectory directory))
            throw new SecurityException("FORBIDDEN");
        return directorySettings(source,directory);
    }

    private static MessageSourceProvider.Settings directorySettings(ConnectionRegistry.Definition source,
                                                                     MessageDirectory directory) {
        if (directory instanceof MessageDirectory.StreamProgress)
            return io.github.rivomesh.cdc.MessageSourceTasks.v1Settings(ConnectionRegistry.v1StreamSource(source));
        var product = directoryProduct(source.product());
        var profile = BrokerMessageBindings.sourceConnection(product);
        if (profile == null) throw new SecurityException("FORBIDDEN");
        if (!profile.structured())
            return new MessageSourceProvider.Settings(ConnectionRegistry.messageLogin(source),source.id(),java.util.Map.of());
        return BrokerMessageBindings.savedSourceSettings(product,
                ConnectionRegistry.structuredMessageSource(source,profile.group()));
    }

    static MessageDirectory.Problem directoryProblem(Throwable cause) {
        for(int i=0;cause!=null && i<12;i++,cause=cause.getCause()) {
            if (cause instanceof MessageDirectory.Failure failure) return failure.problem;
            if (cause instanceof javax.net.ssl.SSLException) return MessageDirectory.Problem.TLS;
            if (cause instanceof java.net.SocketTimeoutException || cause instanceof java.util.concurrent.TimeoutException)
                return MessageDirectory.Problem.TIMEOUT;
            if (cause instanceof java.net.ConnectException || cause instanceof java.net.UnknownHostException
                    || cause instanceof java.net.NoRouteToHostException) return MessageDirectory.Problem.UNREACHABLE;
        }
        return MessageDirectory.Problem.UNAVAILABLE;
    }

    /** Never send raw payloads, keys, headers or reversible encodings to the browser. */
    static String masked(MessageBrowse.Item item) {
        if (item.base64()==null) return "[null]";
        if (item.base64().length()>8000) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var bytes=java.util.Base64.getDecoder().decode(item.base64());
        if (bytes.length!=Math.min(6000,item.bytes()) || item.clipped()!=(item.bytes()>6000))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        if (bytes.length==0) return "[empty]";
        try {
            var text=java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(bytes));
            var shape=new StringBuilder();
            for (int i=0;i<text.length();i++) {
                char c=text.charAt(i);
                if (Character.isISOControl(c) && !Character.isWhitespace(c)) return "[binary]";
                if (shape.length()>=256) return shape+"…";
                if ("{}[],:".indexOf(c)>=0) shape.append(c);
                else if (shape.isEmpty() || shape.charAt(shape.length()-1)!='•') shape.append('•');
            }
            return shape.toString();
        } catch (java.nio.charset.CharacterCodingException binary) {
            return "[binary]";
        }
    }

    static NativeSqlWorkspace.Execution read(ConnectionRegistry.Definition source, JsonNode input,
                                            MessageBrowse.Guard guard) {
        boolean sample = input.has("sample");
        if (sample && !"MASKED".equals(input.path("sample").textValue()))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var request = input.path("cursor");
        if (!input.isObject() || input.size()!=(sample?3:2) || !input.path("revision").isTextual()
                || !request.isObject() || request.size()!=4 || !request.path("topic").isTextual()
                || !request.path("position").isTextual() || !request.path("partition").isInt() || !request.path("limit").isInt())
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var cursor = new MessageBrowse.Cursor(request.path("topic").textValue(),request.path("partition").intValue(),
                request.path("position").textValue(),request.path("limit").intValue());
        var access = guard.require(cursor);
        String product = source.product();
        if (!source.roleEnabled(ConnectionRegistry.Role.SOURCE) || source.archivedAt()!=null
                || !(MessageSources.find(product) instanceof MessageBrowse.Factory factory))
            throw new SecurityException("FORBIDDEN");
        if (!READS.tryAcquire()) throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        long began = System.nanoTime();
        try {
            var saved = factory instanceof MessageDirectory directory
                    ? directorySettings(source,directory)
                    : BrokerMessageBindings.savedSourceSettings(product,ConnectionRegistry.structuredMessageSource(
                            source,BrokerMessageBindings.sourceConnection(product).group()));
            var reader = factory.browser(saved,cursor);
            var items = reader.read(cursor,(topic,partition)->{
                if (!cursor.topic().equals(topic) || cursor.partition()!=partition || guard.require(cursor)!=access)
                    throw new SecurityException("FORBIDDEN");
                return sample ? MessageBrowse.Access.BODY : MessageBrowse.Access.METADATA;
            });
            if (items.size()>cursor.limit() || guard.require(cursor)!=access) throw new SecurityException("FORBIDDEN");
            var columns = sample ? List.of("partition","position","timestamp_ms","bytes","masked_sample","clipped")
                    : List.of("partition","position","timestamp_ms","bytes");
            var rows = items.stream().map(item -> {
                var row = new java.util.ArrayList<>(List.of(Integer.toString(cursor.partition()),item.position(),
                        Long.toString(item.timestamp()),Integer.toString(item.bytes())));
                if (sample) {
                    row.add(masked(item));
                    row.add(Boolean.toString(item.clipped()));
                }
                return List.copyOf(row);
            }).toList();
            return new NativeSqlWorkspace.Execution(List.of(new NativeSqlWorkspace.Tabular(columns,rows,null,
                    rows.size()==cursor.limit())),(System.nanoTime()-began)/1_000_000,false);
        } catch (SecurityException | TaskService.Conflict denied) {
            throw denied;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        } catch (Exception unavailable) {
            if (unavailable instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new TaskService.Conflict("CONNECTION_PROBE_FAILED");
        } finally {
            READS.release();
        }
    }
}
