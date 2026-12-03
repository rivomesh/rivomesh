package io.github.rivomesh.cdc;

/** A source metadata or decoding failure with identifiers and types, without row values or SQL. */
public final class SourceColumnFailure extends IllegalStateException {
    public record Detail(String schema, String table, String column, String type, String oid,
                         Integer typeModifier, String decodedType) {}

    private final Detail detail;

    public SourceColumnFailure(String code, Detail detail, Throwable cause) {
        super(code,cause);
        this.detail = detail;
    }

    public Detail detail() {
        return detail;
    }
}
