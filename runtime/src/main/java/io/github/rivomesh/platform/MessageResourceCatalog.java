package io.github.rivomesh.platform;


import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.MessageSourceProvider.CatalogResource;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageSources;

import java.net.URI;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

/** Builds a bounded page over the metadata returned by a message source Provider. */
final class MessageResourceCatalog {
    private static final String PREFIX = "CONNECTION_EXPLORER_";

    @FunctionalInterface
    interface Connector {
        Collection<CatalogResource> list(String product, String endpoint) throws Exception;
    }

    private MessageResourceCatalog() {}

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition, Connector connector,
                                                BrokerMessageBindings.CatalogBrowse profile, ConnectionRegistry.Role role,
                                                String after, int limit) {
        definition.roleSettings(role == null ? ConnectionRegistry.Role.SINK : role);
        Collection<CatalogResource> listings;
        try {
            if (role == ConnectionRegistry.Role.SOURCE) {
                listings = MessageSources.require(definition.product()).catalogResources(
                        BrokerMessageBindings.savedSourceSettings(definition.product(), ConnectionRegistry.structuredMessageSource(definition,
                                BrokerMessageBindings.sourceConnection(definition.product()).group())));
            } else {
                if (!definition.username().isEmpty() || definition.credential() != null)
                    throw rejected(profile.anonymousDestinationOnlyCode());
                listings = connector.list(definition.product(), checkedEndpoint(definition.endpoint(), profile.scheme()));
            }
        } catch (TaskService.Conflict rejected) {
            throw rejected;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw rejected("TIMEOUT");
        } catch (Exception failure) {
            throw rejected(error(definition.product(), failure instanceof ExecutionException ? failure.getCause() : failure));
        }
        if (listings.size() > profile.maxResources()) throw rejected("NAMESPACE_TOO_LARGE");
        return listings.stream().filter(topic -> !topic.internal() && profile.validName(topic.name()))
                .map(CatalogResource::name).filter(name -> after == null || name.compareTo(after) > 0)
                .distinct().sorted().limit(limit).map(name -> new ConnectionExplorer.Item(name, null, null)).toList();
    }

    private static String checkedEndpoint(String endpoint, String scheme) {
        URI uri;
        try {
            uri = URI.create(endpoint);
        } catch (IllegalArgumentException invalid) {
            throw rejected("PROFILE_MISMATCH");
        }
        String host = uri.getHost();
        int port = uri.getPort();
        if (!scheme.equals(uri.getScheme()) || host == null || port == 0 || port > 65535
                || uri.getUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawAuthority().equals(host + (port < 0 ? "" : ":" + port)) || !"".equals(uri.getRawPath())) {
            throw rejected("PROFILE_MISMATCH");
        }
        return endpoint;
    }

    static Collection<CatalogResource> listDestination(String product, String endpoint) throws Exception {
        return MessageSources.require(product).catalogResources(
                new MessageSourceProvider.Settings(new MessageSourceProvider.Login(endpoint, null, null, List.of()),
                        "connection-explorer", java.util.Map.of()));
    }

    private static String error(String product, Throwable failure) {
        var provider = MessageSources.find(product);
        String nativeCode = provider == null ? null : provider.catalogFailureCode(failure);
        if (nativeCode != null) return nativeCode;
        if (failure instanceof java.util.concurrent.TimeoutException) return "TIMEOUT";
        if (failure instanceof IllegalArgumentException) return "PROFILE_MISMATCH";
        return "QUERY_FAILED";
    }

    private static TaskService.Conflict rejected(String code) {
        return new TaskService.Conflict(PREFIX + code);
    }
}
