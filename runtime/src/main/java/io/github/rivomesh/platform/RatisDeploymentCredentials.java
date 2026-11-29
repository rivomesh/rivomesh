package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/** Reports the loaded transport identity and validates replacement material without publishing secrets. */
final class RatisDeploymentCredentials {
    private static final int MAX_ASSET = 128 * 1024;
    private static final String INVALID = "RATIS_SETTINGS_CERTIFICATE_INVALID";

    record PublicIdentity(String commandKeySha256, String certificateSha256, String caSha256, String validUntil) {}
    record Active(PublicIdentity identity, Map<String,String> assetDigests) {
        void verify(String field, byte[] material) {
            if (!Codec.sha256(material).equals(assetDigests.get(field))) {
                throw new TaskService.Conflict("RATIS_RECOVERY_PROFILE_FILES_CHANGED");
            }
        }
    }

    private RatisDeploymentCredentials() {}

    static Active active(ClusterConfig.Ratis config) throws IOException {
        String key = config.commandKey == null ? null : digestKey(config.commandKey);
        if (config.tls == null) return new Active(new PublicIdentity(key, null, null, null), Map.of());
        var tls = config.tls;
        var certificate = PrivateFiles.read(Path.of(tls.certificate), MAX_ASSET);
        var ca = PrivateFiles.read(Path.of(tls.caCertificate), MAX_ASSET);
        var privateKey = PrivateFiles.read(Path.of(tls.privateKey), MAX_ASSET);
        try {
            var leaf = parseCertificate(certificate);
            var issuer = parseCertificate(ca);
            return new Active(new PublicIdentity(key, sha(leaf), sha(issuer), leaf.getNotAfter().toInstant().toString()),
                    Map.of("certificate", Codec.sha256(certificate), "privateKey", Codec.sha256(privateKey),
                            "caCertificate", Codec.sha256(ca)));
        } catch (GeneralSecurityException invalid) {
            throw new IOException(INVALID, invalid);
        } finally {
            java.util.Arrays.fill(privateKey, (byte) 0);
        }
    }

    static Map<String,Object> review(PublicIdentity active, JsonNode input) {
        int expected = 0;
        var result = new LinkedHashMap<String,Object>();
        if (input.has("commandKey")) {
            expected++;
            String key = digestKey(input.path("commandKey").textValue());
            result.put("commandKeySha256", key);
            result.put("matchesCommandKey", same(key, active.commandKeySha256()));
        }
        if (input.has("certificate")) {
            expected += 4;
            try {
                var certificate = parseCertificate(pem(input.path("certificate")));
                var ca = parseCertificate(pem(input.path("caCertificate")));
                certificate.checkValidity();
                ca.checkValidity();
                if (ca.getBasicConstraints() < 0 || certificate.getBasicConstraints() >= 0
                        || !certificate.getIssuerX500Principal().equals(ca.getSubjectX500Principal())) {
                    throw new IllegalArgumentException(INVALID);
                }
                certificate.verify(ca.getPublicKey());
                var eku = certificate.getExtendedKeyUsage();
                if (eku != null && !eku.contains("2.5.29.37.0")
                        && !(eku.contains("1.3.6.1.5.5.7.3.1") && eku.contains("1.3.6.1.5.5.7.3.2"))) {
                    throw new IllegalArgumentException(INVALID);
                }
                String host = input.path("peerHost").textValue();
                var alternates = certificate.getSubjectAlternativeNames();
                if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.:-]{0,252}") || alternates == null
                        || alternates.stream().noneMatch(name -> (Integer.valueOf(2).equals(name.get(0))
                        || Integer.valueOf(7).equals(name.get(0))) && host.equalsIgnoreCase(name.get(1).toString()))) {
                    throw new IllegalArgumentException("RATIS_SETTINGS_CERTIFICATE_HOST_MISMATCH");
                }
                checkPrivateKey(certificate, input.path("privateKey"));
                String leaf = sha(certificate), issuer = sha(ca);
                result.put("certificateSha256", leaf);
                result.put("caSha256", issuer);
                result.put("matchesCertificate", same(leaf, active.certificateSha256()));
                result.put("matchesCa", same(issuer, active.caSha256()));
                result.put("validUntil", certificate.getNotAfter().toInstant().toString());
            } catch (GeneralSecurityException invalid) {
                throw new IllegalArgumentException(INVALID);
            }
        }
        if (expected == 0 || expected != input.size()) throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
        return result;
    }

    private static void checkPrivateKey(X509Certificate certificate, JsonNode input) throws GeneralSecurityException {
        String pem = new String(pem(input), StandardCharsets.US_ASCII).trim();
        String header = "-----BEGIN PRIVATE KEY-----", footer = "-----END PRIVATE KEY-----";
        if (!pem.startsWith(header) || !pem.endsWith(footer)) throw new IllegalArgumentException(INVALID);
        String der = pem.substring(header.length(), pem.length() - footer.length()).replaceAll("\\s+", "");
        byte[] bytes = Base64.getDecoder().decode(der);
        String algorithm = certificate.getPublicKey().getAlgorithm();
        String signature = switch (algorithm) {
            case "RSA" -> "SHA256withRSA";
            case "EC" -> "SHA256withECDSA";
            case "EdDSA", "Ed25519" -> "Ed25519";
            default -> throw new IllegalArgumentException(INVALID);
        };
        try {
            var privateKey = KeyFactory.getInstance("EdDSA".equals(algorithm) ? "Ed25519" : algorithm)
                    .generatePrivate(new PKCS8EncodedKeySpec(bytes));
            var verifier = Signature.getInstance(signature);
            byte[] inputProof = "rivomesh/tls/key-ownership/v1".getBytes(StandardCharsets.US_ASCII);
            verifier.initSign(privateKey);
            verifier.update(inputProof);
            byte[] proof = verifier.sign();
            verifier.initVerify(certificate.getPublicKey());
            verifier.update(inputProof);
            if (!verifier.verify(proof)) throw new IllegalArgumentException(INVALID);
        } finally {
            java.util.Arrays.fill(bytes, (byte) 0);
        }
    }

    private static byte[] pem(JsonNode value) {
        String contents = value.textValue();
        if (contents == null || contents.isBlank() || contents.length() > MAX_ASSET
                || !StandardCharsets.US_ASCII.newEncoder().canEncode(contents)) throw new IllegalArgumentException(INVALID);
        return contents.getBytes(StandardCharsets.US_ASCII);
    }

    private static String digestKey(String encoded) {
        if (encoded == null || !encoded.matches("[A-Za-z0-9+/]{43}=")) {
            throw new IllegalArgumentException("RATIS_SETTINGS_COMMAND_KEY_INVALID");
        }
        byte[] key = Base64.getDecoder().decode(encoded);
        try {
            if (!encoded.equals(Base64.getEncoder().encodeToString(key))) {
                throw new IllegalArgumentException("RATIS_SETTINGS_COMMAND_KEY_INVALID");
            }
            return Codec.sha256(key);
        } finally {
            java.util.Arrays.fill(key, (byte) 0);
        }
    }

    private static boolean same(String first, String second) {
        return second != null && MessageDigest.isEqual(first.getBytes(StandardCharsets.US_ASCII), second.getBytes(StandardCharsets.US_ASCII));
    }

    private static X509Certificate parseCertificate(byte[] bytes) throws GeneralSecurityException {
        return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(bytes));
    }

    private static String sha(X509Certificate certificate) throws GeneralSecurityException {
        return Codec.sha256(certificate.getEncoded());
    }
}
