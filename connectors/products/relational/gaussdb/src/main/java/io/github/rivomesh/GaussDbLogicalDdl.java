package io.github.rivomesh;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Classifies the documented mppdb_decoding DDL envelopes. Classification never authorizes SQL execution. */
final class GaussDbLogicalDdl {
    static final String DISTRIBUTED_REPLAY_UNSUPPORTED = "GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED";

    enum Format { TDDL, JDDL }
    enum Operation { CREATE, ALTER, DROP, RENAME, TRUNCATE, SELECT_INTO, REINDEX, REFRESH, COMMENT, OTHER }
    enum Kind {
        TABLE, PARTITION, SUBPARTITION, INDEX, FUNCTION, PROCEDURE, TRIGGER, SEQUENCE,
        VIEW, MATERIALIZED_VIEW, PACKAGE, SCHEMA, COLUMN, DATABASE, TYPE, OTHER
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Statement(Format format, Operation operation, Kind kind, String shape) {
        Statement(Format format, Operation operation, Kind kind) { this(format,operation,kind,null); }
    }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Observation(String commitLsn, String commitCsn, String transactionDigest, int statements, boolean mixed,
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

    private static final String DROP_ID = "([a-z_][a-z0-9_]{0,62}|\"[a-z_][a-z0-9_]{0,62}\")";
    private static final String QUALIFIED_NAME = DROP_ID + "\\s*\\.\\s*" + DROP_ID;
    static final Pattern RENAME_TABLE = sql("(?:ALTER\\s+TABLE\\s+(?:ONLY\\s+)?|RENAME\\s+TABLE\\s+)"
            + QUALIFIED_NAME + "(?:\\s+RENAME)?\\s+TO\\s+" + DROP_ID);

    private GaussDbLogicalDdl() {}

    static String includeRenameTargets(String selected, GaussDbSqlDecoding.DdlCommit commit) throws Exception {
        var relations = new java.util.TreeSet<>(List.of(selected.split(",")));
        for (var frame : commit.frames()) {
            var rename = RENAME_TABLE.matcher(Codec.JSON.readTree(frame.data()).path("TDDL").asText());
            if (rename.matches()) relations.add(unquote(rename.group(1))+"."+unquote(rename.group(3)));
        }
        return String.join(",",relations);
    }

    private static String unquote(String identifier) { return identifier.replace("\"", ""); }

    private static Pattern sql(String text) { return Pattern.compile("\\s*" + text + "\\s*;?\\s*", Pattern.CASE_INSENSITIVE); }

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
        return observe(commit,PostgresSourcePosition.format(commit.lsn()),null);
    }

    static Observation observeCsn(GaussDbSqlDecoding.DdlCommit commit) {
        return observe(commit,null,Long.toUnsignedString(commit.lsn()));
    }

    private static Observation observe(GaussDbSqlDecoding.DdlCommit commit, String lsn, String csn) {
        var examples = new ArrayList<Statement>();
        var tables = new java.util.HashMap<String,Integer>();
        var columns = new java.util.HashMap<String,Integer>();
        for (var frame : commit.frames().stream().limit(8).toList()) {
            try {
                var decoded = Codec.JSON.readTree(frame.data());
                var command = identify(decoded);
                String ddl = decoded.path("TDDL").asText();
                if (command != null && ddl.length() <= 8192) {
                    var width = GaussDbDdlBatch.ALTER_VARCHAR.matcher(ddl);
                    if (width.matches()) {
                        // Per-observation ordinals reveal repeated relations without exporting identifiers.
                        String key = width.group(1)+"."+width.group(2);
                        int table = tables.computeIfAbsent(key,k -> tables.size()+1);
                        int column = columns.computeIfAbsent(key+"."+width.group(3),k -> columns.size()+1);
                        command = new Statement(command.format(),command.operation(),command.kind(),
                                "T"+table+".C"+column+" VARCHAR("+width.group(4)+")");
                    }
                }
                if (command != null) examples.add(command);
            } catch (IOException invalid) {
                // The reader already rejects a malformed envelope; omit a detail if it cannot be described.
            }
        }
        return new Observation(lsn,csn,commit.digest(),commit.frames().size(),
                commit.mixed(),List.copyOf(examples));
    }
}
