package io.github.rivomesh.platform;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.text.Normalizer;
import java.util.Arrays;
import java.util.Base64;

final class PasswordCredential {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int ITERATIONS = 600_000;
    private static final String PREFIX = "pbkdf2-sha256-" + ITERATIONS + ".";
    private static final String DUMMY = PREFIX + "AAAAAAAAAAAAAAAAAAAAAA.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    private PasswordCredential() {}

    static String create(String password) {
        String normalized = normalize(password);
        if (normalized == null || normalized.codePointCount(0, normalized.length()) < 15) {
            throw new IllegalArgumentException("ACCOUNT_PASSWORD_INVALID");
        }
        byte[] salt = new byte[16];
        RANDOM.nextBytes(salt);
        byte[] verifier = derive(normalized, salt);
        try {
            var encoding = Base64.getUrlEncoder().withoutPadding();
            return PREFIX + encoding.encodeToString(salt) + "." + encoding.encodeToString(verifier);
        } finally {
            Arrays.fill(verifier, (byte) 0);
        }
    }

    static boolean valid(String verifier) {
        return verifier != null && verifier.startsWith(PREFIX)
                && verifier.substring(PREFIX.length()).matches("[A-Za-z0-9_-]{22}\\.[A-Za-z0-9_-]{43}");
    }

    static boolean matches(String password, String verifier) {
        String normalized = normalize(password);
        if (normalized == null) return false;
        String[] fields = (verifier == null ? DUMMY : verifier).substring(PREFIX.length()).split("\\.", 2);
        var decoder = Base64.getUrlDecoder();
        byte[] observed = derive(normalized, decoder.decode(fields[0]));
        try {
            return MessageDigest.isEqual(observed, decoder.decode(fields[1])) && verifier != null;
        } finally {
            Arrays.fill(observed, (byte) 0);
        }
    }

    private static String normalize(String password) {
        if (password == null || password.length() > 1024 || password.indexOf('\0') >= 0) return null;
        return Normalizer.normalize(password, Normalizer.Form.NFC);
    }

    private static byte[] derive(String password, byte[] salt) {
        char[] input = password.toCharArray();
        var specification = new PBEKeySpec(input, salt, ITERATIONS, 256);
        try {
            return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(specification).getEncoded();
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("ACCOUNT_PASSWORD_CRYPTO_UNAVAILABLE", failure);
        } finally {
            specification.clearPassword();
            Arrays.fill(input, '\0');
        }
    }
}
