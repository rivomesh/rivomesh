package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;

import java.util.List;
import java.util.Map;

public final class RabbitStreamSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory {
    @Override public Page explore(Settings settings, Request request) throws Exception {
        if (request.kind() == Kind.ROOT)
            return Page.of(request,List.of(new Item(Kind.STREAM_LOOKUP,"stream",false,Map.of())));
        if (request.kind() != Kind.STREAM || request.offset()!=0
                || !request.name().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,254}"))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var connection = connection(settings,request.name());
        try (var transport = new RabbitStreamIngress(connection)) {
            var extent = transport.statistics();
            return Page.of(request,List.of(new Item(Kind.STREAM,request.name(),false,Map.of(
                    "vhost",connection.endpoints().getFirst().vhost(),
                    "earliestOffset",extent.first()<0 ? "MISSING" : Long.toString(extent.first()),
                    "committedChunkId",extent.committedChunk()<0 ? "MISSING" : Long.toString(extent.committedChunk()),
                    "committedOffset",extent.committed()<0 ? "MISSING" : Long.toString(extent.committed())))));
        } catch (RabbitStreamIngress.Failure e) {
            throw new Failure(switch (e.code) {
                case "RABBIT_STREAM_SOURCE_TLS_REJECTED" -> Problem.TLS;
                case "RABBIT_STREAM_SOURCE_STREAM_NOT_FOUND" -> Problem.UNAVAILABLE;
                default -> e.retryable ? Problem.UNREACHABLE : Problem.UNAVAILABLE;
            });
        }
    }

    @Override public String product() { return "RABBITMQ_STREAM"; }

    @Override public void validateLogin(Login login) {
        RabbitStreamIngress.Endpoint.parseAll(login.endpoint());
        requireCredentials(login);
    }

    @Override public void validate(Settings settings) {
        var login = settings.login();
        var options = settings.options();
        String host = options.get("host");
        String vhost = options.get("vhost");
        String stream = options.get("stream");
        String consumer = options.get("consumer");
        int port = integer(options, "port", 5552);
        int maximum = integer(options, "maxMessageBytes", 262144);
        if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,253}") || port < 1 || port > 65535
                || vhost == null || vhost.isBlank() || vhost.length() > 128 || vhost.chars().anyMatch(Character::isISOControl)
                || stream == null || !stream.matches("[A-Za-z][A-Za-z0-9_.:-]{0,127}")
                || consumer == null || !consumer.matches("[A-Za-z][A-Za-z0-9_.-]{0,62}")
                || maximum < 1024 || maximum > 1024 * 1024
                || settings.sourceId() == null || !settings.sourceId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("RABBIT_STREAM_SOURCE_CONFIG_INVALID");
        requireCredentials(login);
        var profile = profile(settings);
        if (profile.superStreamPartitions() != 0)
            RabbitStreamIngress.partitionNames(stream, profile.superStreamPartitions());
    }

    @Override public void probe(Login login) throws Exception {
        validateLogin(login);
        var endpoints = RabbitStreamIngress.Endpoint.parseAll(login.endpoint());
        try (var transport = new RabbitStreamIngress(new RabbitStreamIngress.Settings(endpoints,
                login.username(), login.credential(), null, 262144, login.brokerCa()))) {
            // The connection handshake is independent of a task stream.
        }
    }

    @Override public List<Endpoint> connectionEndpoints(String endpoint) {
        return RabbitStreamIngress.Endpoint.parseAll(endpoint).stream()
                .map(value -> new Endpoint(value.uri(), value.host(), value.port(), value.vhost(), value.tls())).toList();
    }

    private static RabbitStreamIngress.Settings connection(Settings settings, String stream) {
        var login = settings.login();
        var options = settings.options();
        return new RabbitStreamIngress.Settings(options.get("host"), integer(options, "port", 5552),
                options.get("vhost"), login.username(), login.credential(), stream,
                integer(options, "maxMessageBytes", 262144), Boolean.parseBoolean(options.get("tls")), login.fallbackEndpoints(), login.brokerCa());
    }

    @Override public String probeStatus(Settings settings) {
        var probe = connection(settings,"rivomesh_connection_probe");
        try (var transport = new RabbitStreamIngress(probe)) {
            transport.extent();
            return "CONNECTION_REACHABLE";
        } catch (RabbitStreamIngress.Failure rejected) {
            return switch (rejected.code) {
                case "RABBIT_STREAM_SOURCE_STREAM_NOT_FOUND" -> "CONNECTION_REACHABLE";
                case "RABBIT_STREAM_SOURCE_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
            };
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        var profile = profile(settings);
        return profile.superStreamPartitions() == 0 ? new RabbitStreamCdcSource(profile, pipelineId, generation)
                : new RabbitSuperStreamCdcSource(profile, pipelineId, generation);
    }

    private static RabbitStreamCdcSource.Settings profile(Settings settings) {
        var login = settings.login();
        var options = settings.options();
        var connection = new RabbitStreamIngress.Settings(options.get("host"), integer(options, "port", 5552),
                options.get("vhost"), login.username(), login.credential(), options.get("stream"),
                integer(options, "maxMessageBytes", 262144), Boolean.parseBoolean(options.get("tls")),
                login.fallbackEndpoints(), login.brokerCa());
        return new RabbitStreamCdcSource.Settings(connection, settings.sourceId(), options.get("consumer"),
                integer(options, "superStreamPartitions", 0));
    }

    private static int integer(Map<String, String> options, String name, int fallback) {
        return Integer.parseInt(options.getOrDefault(name, Integer.toString(fallback)));
    }

    private static void requireCredentials(Login login) {
        if (login.username() == null || login.username().isBlank() || login.credential() == null || login.credential().isEmpty())
            throw new IllegalArgumentException("RABBIT_STREAM_SOURCE_CONFIG_INVALID");
    }
}
