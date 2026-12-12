package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.HexFormat;

final class MaxKeyTokenBased {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    record Token(String subject, String ticket, String id, long expires) {}

    static Token read(String supplied, String key, long started, Instant now) {
        try {
            if (supplied == null || supplied.length() > 8192 || !supplied.matches("[A-Za-z0-9_-]+"))
                throw new OidcBrowserLogin.Denied();
            byte[] encrypted = Base64.getUrlDecoder().decode(supplied);
            if (!Base64.getUrlEncoder().withoutPadding().encodeToString(encrypted).equals(supplied))
                throw new OidcBrowserLogin.Denied();
            // MaxKey encrypts a hex-encoded JSON document. Its format does not authenticate the claims.
            var cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key.getBytes(StandardCharsets.US_ASCII), "AES"));
            var clear = HexFormat.of().parseHex(new String(cipher.doFinal(encrypted), StandardCharsets.US_ASCII));
            var json = JSON.readTree(clear);
            String subject = json.path("userId").textValue(), ticket = json.path("online_ticket").textValue();
            String id = json.path("randomId").textValue();
            long at = OffsetDateTime.parse(json.path("at").textValue()).toEpochSecond();
            long expires = OffsetDateTime.parse(json.path("expires").textValue()).toEpochSecond();
            if (!OidcBrowserLogin.validSubject(subject) || !validTicket(ticket)
                    || id == null || !id.matches("[0-9a-fA-F-]{32,36}") || at < started || at > now.getEpochSecond() + 60
                    || expires <= now.getEpochSecond() || expires <= at || expires - at > 300)
                throw new OidcBrowserLogin.Denied();
            return new Token(subject, ticket, id, expires);
        } catch (Exception invalid) {
            throw new OidcBrowserLogin.Denied();
        }
    }

    static boolean validTicket(String ticket) {
        return ticket != null && ticket.matches("[A-Za-z0-9_-]{16,128}");
    }

    private MaxKeyTokenBased() {}
}
