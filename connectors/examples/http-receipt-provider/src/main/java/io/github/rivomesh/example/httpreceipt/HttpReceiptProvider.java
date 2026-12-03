package io.github.rivomesh.example.httpreceipt;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** A small receiver contract with persistent, verifiable per-event acknowledgments. */
public final class HttpReceiptProvider implements ConnectorProvider {
    private static final String PROTOCOL = "HTTP_RECEIPT_V1";
    private static final Profile PROFILE = new Profile("RIVOMESH_HTTP_RECEIPT","HTTP Receipt Receiver",PROTOCOL,
            "META-INF/rivomesh/http-receipt/logo.png",
            List.of(new Option("receiptNamespace","Receipt namespace","回执命名空间",true,null,true)));

    @Override public Profile profile() { return PROFILE; }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        if (endpoint == null) throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        var uri = URI.create(endpoint);
        String host = uri.getHost();
        if (host == null || uri.getRawUserInfo()!=null || uri.getRawQuery()!=null || uri.getRawFragment()!=null
                || !Set.of("","/").contains(uri.getRawPath()) || uri.getPort()==0 || uri.getPort()>65535)
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        boolean local = Set.of("localhost","127.0.0.1","[::1]").contains(host);
        if (!"https".equals(uri.getScheme()) && !("http".equals(uri.getScheme()) && local))
            throw new IllegalArgumentException("HTTP_RECEIPT_TLS_REQUIRED");
        if (credential != null && !credential.matches("[A-Za-z0-9._~-]{1,256}"))
            throw new IllegalArgumentException("HTTP_RECEIPT_CREDENTIAL_INVALID");
    }

    @Override public void validate(Settings settings) { namespace(settings); }

    private static String namespace(Settings settings) {
        String value = settings.options().get("receiptNamespace");
        if (value == null || !value.matches("[a-z][a-z0-9-]{0,62}"))
            throw new IllegalArgumentException("HTTP_RECEIPT_NAMESPACE_INVALID");
        return value;
    }

    @Override public String destinationKey(Settings settings) {
        var location = URI.create(settings.endpoint()).normalize();
        int port = location.getPort() == -1 ? ("https".equals(location.getScheme())?443:80) : location.getPort();
        return location.getScheme()+"://"+location.getHost().toLowerCase(java.util.Locale.ROOT)+":"+port+"/"+namespace(settings);
    }

    @Override public void probe(Settings settings) throws Exception {
        validateConnection(settings.endpoint(),settings.username(),settings.credential());
        var client = new Receiver(settings,null);
        if (!PROTOCOL.equals(client.request("GET","/v1/capabilities",null)))
            throw failure("HTTP_RECEIPT_PROFILE_MISMATCH",false,null);
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        validateConnection(settings.endpoint(),settings.username(),settings.credential());
        validate(settings);
        return new Receiver(settings,binding);
    }

    private static final class Receiver implements ConfirmedPublisher {
        private final Settings settings;
        private final HttpClient client;
        private final String binding;
        private String receiverId;
        private String confirmed;

        Receiver(Settings settings, String binding) {
            this.settings = settings;
            this.binding = binding;
            client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(settings.connectTimeoutMillis()))
                    .followRedirects(HttpClient.Redirect.NEVER).build();
        }

        private String path() { return "/v1/namespaces/"+namespace(settings); }

        String request(String method, String route, byte[] payload) throws Exception {
            var builder = HttpRequest.newBuilder(URI.create(settings.endpoint()).resolve(route))
                    .timeout(Duration.ofMillis(settings.requestTimeoutMillis()));
            if (settings.credential()!=null) builder.header("Authorization","Bearer "+settings.credential());
            if (binding!=null) builder.header("X-Rivomesh-Binding",binding);
            if (payload!=null) builder.header("Content-Type","application/json");
            try {
                var response = client.send(builder.method(method,payload==null?HttpRequest.BodyPublishers.noBody()
                        :HttpRequest.BodyPublishers.ofByteArray(payload)).build(),HttpResponse.BodyHandlers.ofInputStream());
                try (var body = response.body()) {
                    int status = response.statusCode();
                    if (status == 401 || status == 403) throw failure("BROKER_AUTHENTICATION_REJECTED",false,null);
                    if (status == 404) throw failure("HTTP_RECEIPT_RESOURCE_MISSING",false,null);
                    if (status == 409) throw failure("HTTP_RECEIPT_RESOURCE_CHANGED",false,null);
                    if (status < 200 || status >= 300) throw failure("HTTP_RECEIPT_REQUEST_FAILED",status>=500||status==429,null);
                    var bytes = body.readNBytes(257);
                    if (bytes.length>256) throw failure("HTTP_RECEIPT_RESPONSE_INVALID",false,null);
                    return new String(bytes,StandardCharsets.US_ASCII).strip();
                }
            } catch (IOException unavailable) {
                throw failure("HTTP_RECEIPT_CONNECTION_UNAVAILABLE",true,unavailable);
            }
        }

        private void observeIdentity(String method) throws Exception {
            String observed = request(method,path(),null);
            try {
                if (!UUID.fromString(observed).toString().equals(observed)) throw new IllegalArgumentException();
            } catch (IllegalArgumentException invalid) {
                throw failure("HTTP_RECEIPT_RESPONSE_INVALID",false,null);
            }
            if (receiverId!=null && !receiverId.equals(observed)) throw failure("HTTP_RECEIPT_RESOURCE_CHANGED",false,null);
            receiverId=observed;
        }

        private void verifyPrevious() throws Exception {
            if (confirmed == null) return;
            String[] prior = confirmed.split(":",3);
            if (!request("GET",path()+"/events/"+prior[1],null).equals(prior[2]))
                throw failure("HTTP_RECEIPT_PRECEDING_EVENT_CHANGED",false,null);
        }

        @Override public void prepare(Set<String> destinations) throws Exception {
            observeIdentity(confirmed==null&&settings.autoCreate()?"PUT":"GET");
            verifyPrevious();
        }
        @Override public void require(Set<String> destinations) throws Exception {
            observeIdentity("GET");
            verifyPrevious();
        }
        @Override public String identity() { return receiverId==null ? null : PROTOCOL+":"+namespace(settings)+":"+receiverId; }
        @Override public boolean requiresProgress() { return true; }
        @Override public String confirmedProgress() { return confirmed; }
        @Override public void resumeProgress(String progress) {
            if (progress!=null && !progress.matches("HTTP_RECEIPT_V1:[A-Za-z0-9_-]{1,1400}:[0-9a-f]{64}"))
                throw new IllegalStateException("HTTP_RECEIPT_PROGRESS_INVALID");
            confirmed=progress;
        }
        @Override public void publish(List<Message> messages) throws Exception {
            if (messages.isEmpty()) return;
            observeIdentity("GET");
            verifyPrevious();
            String progress=confirmed;
            for (var message : messages) {
                String event=Base64.getUrlEncoder().withoutPadding().encodeToString(message.id.getBytes(StandardCharsets.UTF_8));
                if (event.length()>1400) throw failure("HTTP_RECEIPT_EVENT_ID_INVALID",false,null);
                String digest=Codec.sha256(message.body);
                if (!request("PUT",path()+"/events/"+event,message.body).equals(digest))
                    throw failure("HTTP_RECEIPT_CONFIRMATION_MISMATCH",false,null);
                progress=PROTOCOL+":"+event+":"+digest;
            }
            observeIdentity("GET");
            confirmed=progress;
        }
        @Override public void close() { client.close(); }
    }

    private static SyncFailure failure(String code, boolean retryable, Throwable cause) {
        return new SyncFailure(code,"MESSAGE_PUBLICATION",retryable,"HTTP receiver could not confirm publication",cause,null,0,null);
    }
}
