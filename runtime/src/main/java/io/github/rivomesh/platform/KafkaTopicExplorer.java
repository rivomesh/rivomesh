package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.KafkaTopicMetadata;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;

import java.net.URI;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.regex.Pattern;

/** A bounded page over the topic metadata the Kafka broker returns to this connection. */
final class KafkaTopicExplorer {
    private static final int MAX_TOPICS = 1024;
    private static final Pattern NAME = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final String PREFIX = "CONNECTION_EXPLORER_";

    @FunctionalInterface
    interface Connector {
        Collection<TopicListing> list(String endpoint) throws Exception;
    }

    private KafkaTopicExplorer() {}

    static boolean validName(String name) {
        return name != null && !name.equals(".") && !name.equals("..") && NAME.matcher(name).matches();
    }

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition, Connector connector,
                                                ConnectionRegistry.Role role, String after, int limit) {
        var selected = definition.forRole(role == null ? ConnectionRegistry.Role.SINK : role);
        Collection<TopicListing> listings;
        try {
            if (role == ConnectionRegistry.Role.SOURCE) {
                listings = KafkaTopicMetadata.listSource(ConnectionRegistry.kafkaSource(selected));
            } else {
                if (!selected.username().isEmpty() || selected.credential() != null)
                    throw rejected("KAFKA_SECURITY_UNAVAILABLE");
                listings = connector.list(checkedEndpoint(selected.endpoint()));
            }
        } catch (TaskService.Conflict profile) {
            throw profile;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw rejected("TIMEOUT");
        } catch (Exception failure) {
            throw rejected(error(failure instanceof ExecutionException ? failure.getCause() : failure));
        }
        if (listings.size() > MAX_TOPICS) throw rejected("NAMESPACE_TOO_LARGE");
        return listings.stream().filter(topic -> !topic.isInternal() && validName(topic.name()))
                .map(TopicListing::name).filter(name -> after == null || name.compareTo(after) > 0)
                .distinct().sorted().limit(limit).map(name -> new ConnectionExplorer.Item(name, null, null)).toList();
    }

    private static String checkedEndpoint(String endpoint) {
        URI uri;
        try {
            uri = URI.create(endpoint);
        } catch (IllegalArgumentException invalid) {
            throw rejected("PROFILE_MISMATCH");
        }
        String host = uri.getHost();
        int port = uri.getPort();
        if (!"kafka".equals(uri.getScheme()) || host == null || port == 0 || port > 65535
                || uri.getUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawAuthority().equals(host + (port < 0 ? "" : ":" + port)) || !"".equals(uri.getRawPath())) {
            throw rejected("PROFILE_MISMATCH");
        }
        return endpoint;
    }

    private static String error(Throwable failure) {
        if (failure instanceof java.util.concurrent.TimeoutException
                || failure instanceof org.apache.kafka.common.errors.TimeoutException) return "TIMEOUT";
        if (failure instanceof AuthenticationException) return "AUTHENTICATION_REJECTED";
        if (failure instanceof AuthorizationException) return "FORBIDDEN";
        if (failure instanceof ConfigException || failure instanceof IllegalArgumentException) return "PROFILE_MISMATCH";
        return "QUERY_FAILED";
    }

    private static TaskService.Conflict rejected(String code) {
        return new TaskService.Conflict(PREFIX + code);
    }
}
