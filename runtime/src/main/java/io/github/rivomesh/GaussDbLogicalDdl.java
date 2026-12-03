package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Classifies the documented mppdb_decoding DDL envelopes. Classification never authorizes SQL execution. */
final class GaussDbLogicalDdl {
    enum Format { TDDL, JDDL }
    enum Operation { CREATE, ALTER, DROP, RENAME, TRUNCATE, SELECT_INTO, REINDEX, REFRESH, COMMENT, OTHER }
    enum Kind {
        TABLE, PARTITION, SUBPARTITION, INDEX, FUNCTION, PROCEDURE, TRIGGER, SEQUENCE,
        VIEW, MATERIALIZED_VIEW, PACKAGE, SCHEMA, COLUMN, DATABASE, TYPE, OTHER
    }

    record Statement(Format format, Operation operation, Kind kind) {}
    record Observation(String commitLsn, String transactionDigest, int statements, boolean mixed,
                       List<Statement> examples) {}

    private static final Pattern COMMAND = Pattern.compile("""
            (?ix)^\\s*(CREATE|ALTER|DROP|RENAME|TRUNCATE|REINDEX|REFRESH|COMMENT|SELECT)\\s+
            (?:(?:OR\\s+REPLACE|GLOBAL|LOCAL|TEMPORARY|TEMP|UNLOGGED|UNIQUE|INCREMENTAL|ON)\\s+)*
            (MATERIALIZED\\s+VIEW|TABLE|SUBPARTITION|PARTITION|INDEX|FUNCTION|PROCEDURE|TRIGGER|
             SEQUENCE|VIEW|PACKAGE|SCHEMA|COLUMN|DATABASE|TYPE)\\b
            """);
    private static final Pattern ACTION = Pattern.compile(
            "(?i)^\\s*(CREATE|ALTER|DROP|RENAME|TRUNCATE|REINDEX|REFRESH|COMMENT|SELECT)\\b");
    private static final Pattern TABLE_PARTITION = Pattern.compile(
            "(?i)^\\s*ALTER\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?(?:[a-z0-9_$]+|\"(?:[^\"]|\"\")+\")"
                    + "(?:\\s*\\.\\s*(?:[a-z0-9_$]+|\"(?:[^\"]|\"\")+\"))?\\s+"
                    + "(?:ADD|DROP|TRUNCATE|RENAME|EXCHANGE|SPLIT|MERGE|ATTACH|DETACH|MODIFY)\\s+(SUBPARTITION|PARTITION)\\b");
    private static final Pattern FORMAT_PARAMETER = Pattern.compile("%\\{[^{}]{1,80}}[a-zA-Z]");

    private GaussDbLogicalDdl() {}

    static Statement identify(JsonNode row) throws IOException {
        if (!row.has("TDDL") && !row.has("JDDL")) return null;
        boolean text = row.has("TDDL");
        JsonNode payload = row.get(text ? "TDDL" : "JDDL");
        String normalized = text ? payload.textValue() : payload.path("fmt").textValue();
        if (row.size() != 1 || !text && !payload.isObject() || normalized == null || normalized.isBlank())
            throw new IOException("GAUSSDB_DDL_FRAME_INVALID");
        return classify(text ? Format.TDDL : Format.JDDL,normalized);
    }

    static Statement classify(Format format, String head) {
        String syntax = format == Format.JDDL ? FORMAT_PARAMETER.matcher(head).replaceAll(" ") : head;
        var command = COMMAND.matcher(syntax);
        if (command.find()) {
            var kind = Kind.valueOf(command.group(2).strip().replaceAll("\\s+","_").toUpperCase(Locale.ROOT));
            if (kind == Kind.TABLE) {
                var partition = TABLE_PARTITION.matcher(syntax);
                if (partition.find()) kind = Kind.valueOf(partition.group(1).toUpperCase(Locale.ROOT));
            }
            return new Statement(format,action(command.group(1)),kind);
        }
        var action = ACTION.matcher(syntax);
        Operation operation = action.find()?action(action.group(1)):Operation.OTHER;
        return new Statement(format,operation,operation == Operation.TRUNCATE || operation == Operation.SELECT_INTO
                ? Kind.TABLE : Kind.OTHER);
    }

    private static Operation action(String keyword) {
        return "SELECT".equalsIgnoreCase(keyword) ? Operation.SELECT_INTO : Operation.valueOf(keyword.toUpperCase(Locale.ROOT));
    }

    static Observation observe(GaussDbSqlDecoding.DdlCommit commit) {
        var examples = new ArrayList<Statement>();
        for (var frame : commit.frames().stream().limit(8).toList()) {
            try {
                var command = identify(Codec.JSON.readTree(frame.data()));
                if (command != null) examples.add(command);
            } catch (IOException invalid) {
                // The reader already rejects a malformed envelope; omit a detail if it cannot be described.
            }
        }
        return new Observation(PostgresSourcePosition.format(commit.lsn()),commit.digest(),commit.frames().size(),
                commit.mixed(),List.copyOf(examples));
    }
}
