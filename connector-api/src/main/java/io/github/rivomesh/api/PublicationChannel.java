package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

public final class PublicationChannel {
    private PublicationChannel() {}

    public static String table(String namespace, TableSchema table, String physicalName) {
        String name = physicalName;
        if (!name.matches("[A-Za-z0-9_]{1,128}") || name.startsWith("__") || name.startsWith("_rm_"))
            name = "_rm_" + Codec.sha256(table.id);
        return namespace + "." + name;
    }
}
