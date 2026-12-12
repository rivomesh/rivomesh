package io.github.rivomesh.platform;

import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.util.Arrays;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;

/** Wraps one-time keys so sensitive replies can transit the replicated request slots. */
final class RatisReplyRecipient {
    private RatisReplyRecipient() {}

    static KeyPair create() throws GeneralSecurityException {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    static String encode(KeyPair recipient) {
        return Base64.getEncoder().encodeToString(recipient.getPublic().getEncoded());
    }

    static String wrap(String encodedRecipient, byte[] key) throws GeneralSecurityException {
        var recipient = KeyFactory.getInstance("RSA").generatePublic(
                new X509EncodedKeySpec(Base64.getDecoder().decode(encodedRecipient)));
        if (!(recipient instanceof RSAPublicKey rsa) || rsa.getModulus().bitLength() != 2048)
            throw new GeneralSecurityException();
        return Base64.getEncoder().encodeToString(oaep(Cipher.ENCRYPT_MODE, rsa).doFinal(key));
    }

    static byte[] unwrap(KeyPair recipient, String wrappedKey) throws GeneralSecurityException {
        return oaep(Cipher.DECRYPT_MODE, recipient.getPrivate()).doFinal(Base64.getDecoder().decode(wrappedKey));
    }

    record Sealed(String payload, String wrappedKey) {
        static Sealed seal(String purpose, String binding, String content, String recipient) throws GeneralSecurityException {
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            try {
                return new Sealed(cipher(purpose, key).seal(binding, content), wrap(recipient, key));
            } finally {
                Arrays.fill(key, (byte) 0);
            }
        }

        String open(String purpose, String binding, KeyPair recipient) throws GeneralSecurityException {
            byte[] key = unwrap(recipient, wrappedKey);
            try {
                return cipher(purpose, key).open(binding, payload);
            } finally {
                Arrays.fill(key, (byte) 0);
            }
        }

        private static ControlCipher cipher(String purpose, byte[] key) {
            return new ControlCipher(Base64.getEncoder().encodeToString(key), purpose, "reply");
        }
    }

    private static Cipher oaep(int operation, Key key) throws GeneralSecurityException {
        var cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-256AndMGF1Padding");
        cipher.init(operation, key, new OAEPParameterSpec("SHA-256", "MGF1",
                MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT));
        return cipher;
    }
}
