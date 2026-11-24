package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.Codec;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Grpc;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;

import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.util.Set;

/** Refuses Raft traffic from a certificate that is outside the group's admission policy. */
final class RatisPeerAdmission implements ServerInterceptor {
    private final Set<String> bootstrap;
    private final String joiningFingerprint;
    private volatile Set<String> certificates;
    private volatile Set<String> retired = Set.of();

    RatisPeerAdmission(Set<String> certificates, String joiningFingerprint) {
        bootstrap = Set.copyOf(certificates);
        this.certificates = bootstrap;
        this.joiningFingerprint = joiningFingerprint;
    }

    void membership(RatisVoterMembership.State state) {
        if (state == null) {
            certificates = bootstrap;
            retired = Set.of();
        } else {
            var active = new java.util.HashSet<String>();
            state.voters().values().forEach(voter -> active.add(voter.certificateSha256()));
            retired = Set.copyOf(state.retired().keySet());
            // An incoming peer may replay membership entries from before its trusted seeds joined.
            if (joiningFingerprint != null && !active.contains(joiningFingerprint) && !retired.contains(joiningFingerprint)) {
                active.addAll(bootstrap);
                active.removeAll(retired);
            }
            certificates = Set.copyOf(active);
        }
    }

    boolean previouslyAdmitted(String fingerprint) {
        return certificates.contains(fingerprint) || retired.contains(fingerprint);
    }

    @Override
    public <Request, Reply> ServerCall.Listener<Request> interceptCall(ServerCall<Request, Reply> call, Metadata headers,
                                                                      ServerCallHandler<Request, Reply> next) {
        var certificate = fingerprint(call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION));
        if (certificate == null || !certificates.contains(certificate)) {
            deny(call);
            return new ServerCall.Listener<>() {};
        }
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(next.startCall(call, headers)) {
            private boolean denied;

            private boolean allowed() {
                if (!denied && !certificates.contains(certificate)) {
                    denied = true;
                    deny(call);
                }
                return !denied;
            }

            @Override
            public void onMessage(Request message) {
                if (allowed()) super.onMessage(message);
            }

            @Override
            public void onHalfClose() {
                if (allowed()) super.onHalfClose();
            }
        };
    }

    private static void deny(ServerCall<?, ?> call) {
        call.close(Status.PERMISSION_DENIED.withDescription("RIVOMESH_RAFT_PEER_NOT_ADMITTED"), new Metadata());
    }

    private static String fingerprint(SSLSession session) {
        if (session == null) return null;
        try {
            var chain = session.getPeerCertificates();
            return chain.length == 0 ? null : Codec.sha256(chain[0].getEncoded());
        } catch (CertificateException | IOException invalid) {
            return null;
        }
    }

    static String fingerprint(Path path) throws IOException {
        try (var pem = Files.newInputStream(path)) {
            var cert = CertificateFactory.getInstance("X.509").generateCertificate(pem);
            return Codec.sha256(cert.getEncoded());
        } catch (CertificateException invalid) {
            throw new IOException("CONTROL_RATIS_TLS_CERTIFICATE_INVALID", invalid);
        }
    }
}
