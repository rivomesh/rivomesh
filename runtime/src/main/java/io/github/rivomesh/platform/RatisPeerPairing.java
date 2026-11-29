package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;

import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Confirms a not-yet-admitted peer over the mutually authenticated Raft transport. */
final class RatisPeerPairing {
    private static final String SERVICE = "rivomesh.raft.PeerPairing";
    private static final MethodDescriptor<byte[], byte[]> VERIFY = MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "verify"))
            .setRequestMarshaller(new Frame())
            .setResponseMarshaller(new Frame())
            .build();

    record Challenge(String group, RatisVoterMembership.Voter voter, String nonce, String code) {}
    record Proof(String mac) {}

    private RatisPeerPairing() {}

    static ServerServiceDefinition service(String group, RatisVoterMembership.Voter local, String codeHash,
                                           ControlCipher cipher, BooleanSupplier admitted) {
        return ServerServiceDefinition.builder(SERVICE).addMethod(VERIFY, ServerCalls.asyncUnaryCall((wire, reply) -> {
            try {
                var challenge = Model.JSON.readValue(wire, Challenge.class);
                if (admitted.getAsBoolean() || !group.equals(challenge.group()) || !local.equals(challenge.voter())
                        || !codeValid(challenge.code()) || !UUID.fromString(challenge.nonce()).toString().equals(challenge.nonce())
                        || !MessageDigest.isEqual(codeHash.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                                AccountDirectory.hash(challenge.code()).getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                    throw new IllegalArgumentException();
                }
                reply.onNext(Model.JSON.writeValueAsBytes(new Proof(cipher.signature(signatureDomain(challenge)))));
                reply.onCompleted();
            } catch (IOException | RuntimeException invalid) {
                reply.onError(Status.PERMISSION_DENIED.withDescription("CONTROL_VOTER_PAIRING_REFUSED").asRuntimeException());
            }
        })).build();
    }

    static void verify(ClusterConfig cluster, RatisVoterMembership.Voter candidate, String code) throws IOException {
        if (!codeValid(code)) throw new IllegalArgumentException("CONTROL_VOTER_PAIRING_CODE_INVALID");
        var tls = cluster.ratis.tls;
        var address = URI.create("grpc://" + candidate.address());
        var cipher = new ControlCipher(cluster.ratis.commandKey, cluster.id, "ratis-peer-pairing");
        var challenge = new Challenge(cluster.id, candidate, UUID.randomUUID().toString(), code);
        var channel = NettyChannelBuilder.forAddress(address.getHost(), address.getPort())
                .sslContext(GrpcSslContexts.forClient().trustManager(pinnedTrust(tls, candidate.certificateSha256()))
                        .keyManager(Path.of(tls.certificate).toFile(), Path.of(tls.privateKey).toFile()).build())
                .build();
        try {
            var reply = ClientCalls.blockingUnaryCall(channel, VERIFY, CallOptions.DEFAULT.withDeadlineAfter(6, TimeUnit.SECONDS),
                    Model.JSON.writeValueAsBytes(challenge));
            var proof = Model.JSON.readValue(reply, Proof.class);
            if (!cipher.matches(signatureDomain(challenge), proof.mac())) {
                throw new TaskService.Conflict("CONTROL_VOTER_PAIRING_PROOF_INVALID");
            }
        } catch (StatusRuntimeException unavailable) {
            String codeName = unavailable.getStatus().getCode() == Status.Code.PERMISSION_DENIED
                    ? "CONTROL_VOTER_PAIRING_REFUSED" : "CONTROL_VOTER_PAIRING_UNAVAILABLE";
            throw new TaskService.Conflict(codeName);
        } finally {
            channel.shutdownNow();
        }
    }

    private static boolean codeValid(String value) {
        return value != null && value.matches("[A-Za-z0-9_-]{43}");
    }

    private static String signatureDomain(Challenge challenge) throws IOException {
        return "ratis-peer-pairing-v1\n" + Model.JSON.writeValueAsString(challenge);
    }

    private static X509TrustManager pinnedTrust(ClusterConfig.Tls tls, String expected) throws IOException {
        X509TrustManager authority;
        try (var stream = Files.newInputStream(Path.of(tls.caCertificate))) {
            var store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            var factory = CertificateFactory.getInstance("X.509");
            int index = 0;
            for (var certificate : factory.generateCertificates(stream)) {
                store.setCertificateEntry("ca-" + index++, certificate);
            }
            var manager = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            manager.init(store);
            authority = java.util.Arrays.stream(manager.getTrustManagers())
                    .filter(X509TrustManager.class::isInstance).map(X509TrustManager.class::cast).findFirst().orElseThrow();
        } catch (GeneralSecurityException failure) {
            throw new IOException("CONTROL_RATIS_TLS_CERTIFICATE_INVALID", failure);
        }
        return new X509TrustManager() {
            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authentication) throws CertificateException {
                authority.checkServerTrusted(chain, authentication);
                if (chain.length == 0 || !expected.equals(Codec.sha256(chain[0].getEncoded()))) {
                    throw new CertificateException("CONTROL_VOTER_CERTIFICATE_MISMATCH");
                }
            }

            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authentication) throws CertificateException {
                authority.checkClientTrusted(chain, authentication);
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return authority.getAcceptedIssuers();
            }
        };
    }

    private static final class Frame implements MethodDescriptor.Marshaller<byte[]> {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream value) {
            try {
                byte[] wire = value.readNBytes(2049);
                if (wire.length > 2048) throw new IOException();
                return wire;
            } catch (IOException invalid) {
                throw Status.INVALID_ARGUMENT.withDescription("CONTROL_VOTER_PAIRING_FRAME_INVALID").asRuntimeException();
            }
        }
    }
}
