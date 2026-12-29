package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;

import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.MessageDirectory;
import io.github.rivomesh.api.MessageBrowse;
import io.nats.client.AuthenticationException;
import io.nats.client.JetStreamApiException;

import javax.net.ssl.SSLException;
import java.io.IOException;

import java.util.List;

public final class JetStreamSourceProvider implements MessageSourceProvider, MessageDirectory.StreamProgress, MessageBrowse.Factory {
    @Override public MessageBrowse.Cursor example() {
        return new MessageBrowse.Cursor("orders", 0, "0", 10);
    }

    @Override public MessageBrowse browser(Settings settings, MessageBrowse.Cursor selected) {
        validateLogin(settings.login());
        return (cursor, guard) -> {
            if (!selected.equals(cursor) || cursor.partition()!=0 || !validStream(cursor.topic())
                    || !cursor.position().matches("0|[1-9][0-9]{0,18}"))
                throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
            long start = Long.parseLong(cursor.position());
            guard.require(cursor);
            try (var transport = new NatsIngressStream(settings.login(), null, null, null)) {
                return transport.sample(cursor, start, guard);
            }
        };
    }

    private static boolean validStream(String name) {
        return name.matches("[A-Za-z][A-Za-z0-9_-]{0,62}");
    }

    public static final String PRODUCT = "NATS_JETSTREAM";

    @Override public CatalogEvidence catalogEvidence() {
        var profile = new ConnectorCapability.Profile("2.11.8", "STANDALONE_DURABLE_PULL",
                List.of(ConnectorCapability.Mode.INCREMENTAL));
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "NATS 2.11.8 file stream to PostgreSQL 17.12 and Kafka 3.9.2 RivoMesh events: durable pull, AckSync after journaling, replay and original stream recovery.",
                "NATS 2.11.8 文件 Stream 到 PostgreSQL 17.12 及 Kafka 3.9.2 的 RivoMesh 事件已验证持久拉取、日志写入后同步确认、重投和原存储接管。", List.of(profile));
    }

    @Override public String product() { return PRODUCT; }
    @Override public void validateLogin(Login login) { NatsJetStreamCdcSource.validateLogin(login); }

    @Override public void validate(Settings settings) {
        NatsJetStreamCdcSource.validate(settings);
    }

    @Override public void probe(Login login) throws Exception {
        validateLogin(login);
        try (var transport = new NatsIngressStream(login, null, null, null)) {
            transport.checkAccount();
        }
    }

    @Override public String probeStatus(Login login) {
        try {
            probe(login);
            return "CONNECTION_REACHABLE";
        } catch (JetStreamApiException rejected) {
            return rejected.getErrorCode() == 401 || rejected.getErrorCode() == 403
                    ? "CONNECTION_AUTHORIZATION_FAILED" : "CONNECTION_PROBE_FAILED";
        } catch (SSLException rejected) {
            return "CONNECTION_TLS_REJECTED";
        } catch (AuthenticationException rejected) {
            return "CONNECTION_AUTHENTICATION_FAILED";
        } catch (IOException unavailable) {
            return "CONNECTION_NETWORK_UNAVAILABLE";
        } catch (IllegalArgumentException | IllegalStateException unavailable) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public Page explore(Settings settings, Request request) throws Exception {
        if (request.kind()!=Kind.STREAM || !validStream(request.name()))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        validateLogin(settings.login());
        try (var transport = new NatsIngressStream(settings.login(), null, null, null)) {
            var consumers = transport.consumers(request.name());
            if (consumers.size()>2000) throw new Failure(Problem.UNAVAILABLE);
            var items = new java.util.ArrayList<Item>();
            for (var consumer : consumers) {
                if (!request.name().equals(consumer.getStreamName())) throw new Failure(Problem.UNAVAILABLE);
                var fields = java.util.Map.of(
                        "deliverySequence", Long.toString(consumer.getDelivered().getConsumerSequence()),
                        "streamSequence", Long.toString(consumer.getDelivered().getStreamSequence()),
                        "ackFloor", Long.toString(consumer.getAckFloor().getStreamSequence()),
                        "streamLag", Long.toString(consumer.getNumPending()),
                        "pendingEntries", Long.toString(consumer.getNumAckPending()),
                        "waitingPulls", Long.toString(consumer.getNumWaiting()),
                        "redelivered", Long.toString(consumer.getRedelivered()));
                items.add(new Item(Kind.CONSUMER,consumer.getName(),false,fields));
            }
            items.sort(java.util.Comparator.comparing(Item::name));
            return Page.of(request,items);
        } catch (JetStreamApiException rejected) {
            throw new Failure(rejected.getErrorCode()==401 || rejected.getErrorCode()==403
                    ? Problem.AUTHORIZATION : Problem.UNAVAILABLE);
        } catch (AuthenticationException rejected) {
            throw new Failure(Problem.AUTHENTICATION);
        }
    }

    @Override public List<String> resources(Login login) throws Exception {
        validateLogin(login);
        try (var transport = new NatsIngressStream(login, null, null, null)) {
            return transport.streamNames();
        }
    }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        validate(settings);
        return new NatsJetStreamCdcSource(settings, pipelineId, generation);
    }

    @Override
    public void validateTask(Settings settings, TaskScope.Source scope) {
        if (scope.healthCheckMillis() < 100 || scope.maximumRows() < 1
                || !scope.databases().equals(List.of("jetstream")))
            throw new IllegalArgumentException("NATS_SOURCE_CONFIG_INVALID");
        validate(settings);
        for (var target : scope.targets()) {
            if (target == null || !("POSTGRESQL".equals(target.product()) || "KAFKA".equals(target.product()))
                    || target.mode() != TaskScope.Mode.INCREMENTAL_ONLY || target.postgresExistingForeignKeys()
                    || target.routeCount() == null || target.hasCustomRoutes())
                throw new IllegalArgumentException("NATS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }
}
