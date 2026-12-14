package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.*;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public final class Codec {
    public static final ObjectMapper JSON=new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private Codec(){}
    public static String encode(Object value){try{return JSON.writeValueAsString(value);}catch(Exception e){throw new IllegalArgumentException("ENCODING_FAILED",e);}}
    public static <T>T decode(String value,Class<T> type){try{return JSON.readValue(value,type);}catch(Exception e){throw new IllegalArgumentException("DECODING_FAILED",e);}}
    public static String sha256(String value){return sha256(value.getBytes(StandardCharsets.UTF_8));}
    public static String sha256(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    }

    public static String readBounded(Reader input, int maximumBytes, String missing, String tooLarge) throws IOException {
        if (input == null) throw new IllegalStateException(missing);
        try (Reader reader = input) {
            var text = new StringBuilder();
            var buffer = new char[4096];
            int size;
            while ((size = reader.read(buffer)) != -1) {
                if (size > maximumBytes - text.length()) throw new IllegalStateException(tooLarge);
                text.append(buffer, 0, size);
            }
            String value = text.toString();
            if (value.getBytes(StandardCharsets.UTF_8).length > maximumBytes) throw new IllegalStateException(tooLarge);
            return value;
        }
    }
}
