package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

/** Preserves JSON integers and decimal precision across connector boundaries. */
public final class JsonText {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
            .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private JsonText() {}

    public static String normalize(String value) {
        if (value == null) return null;
        try {
            var node = JSON.readTree(value);
            if (node == null) throw new IllegalArgumentException("JSON_VALUE_EMPTY");
            return JSON.writeValueAsString(node);
        } catch (Exception failure) {
            throw new IllegalArgumentException("JSON_VALUE_INVALID", failure);
        }
    }
}
