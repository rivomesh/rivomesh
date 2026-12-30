package io.github.rivomesh;

import java.sql.Types;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Fixed native OIDs only. The grid uses distinct long text representations for JSON and JSONB. */
enum PgGridType {
    INT1(5545, Types.TINYINT, "int1"),
    INT2(21, Types.SMALLINT, "int2"),
    TIMESTAMP(1114, Types.TIMESTAMP, "timestamp"),
    NVARCHAR2(3969, Types.NVARCHAR, "nvarchar2"),
    TEXT_ARRAY(1009, Types.ARRAY, "text[]"),
    JSONB(3802, Types.LONGVARCHAR, "jsonb"),
    JSON(114, Types.LONGNVARCHAR, "json"),
    NUMERIC(1700, Types.NUMERIC, "numeric"),
    BOOL(16, Types.BOOLEAN, "bool"),
    DATE(1082, Types.DATE, "date"),
    TIME(1083, Types.TIME, "time"),
    CHAR(1042, Types.CHAR, "bpchar"),
    CLOB(90, Types.CLOB, "clob"),
    UUID(2950, Types.OTHER, "uuid"),
    TIMESTAMPTZ(1184, Types.TIMESTAMP_WITH_TIMEZONE, "timestamptz"),
    FLOAT4(700, Types.REAL, "float4"),
    FLOAT8(701, Types.DOUBLE, "float8");

    final int oid, jdbc;
    final String cast;
    PgGridType(int oid, int jdbc, String cast) {
        this.oid = oid;
        this.jdbc = jdbc;
        this.cast = cast;
    }

    private static final Map<Integer,PgGridType> OIDS = Stream.of(values())
            .collect(Collectors.toUnmodifiableMap(t -> t.oid, Function.identity()));
    private static final Map<Integer,PgGridType> JDBC = Stream.of(values())
            .collect(Collectors.toUnmodifiableMap(t -> t.jdbc, Function.identity()));

    private static final Map<String,PgGridType> CASTS = Stream.of(values())
            .collect(Collectors.toUnmodifiableMap(t -> t.cast, Function.identity()));

    static PgGridType byCast(String cast) { return cast==null ? null : CASTS.get(cast); }
    static PgGridType byOid(int oid) { return OIDS.get(oid); }
    static PgGridType byJdbc(int jdbc) { return JDBC.get(jdbc); }
    boolean vendorOnly() { return this == INT1 || this == NVARCHAR2 || this == CLOB; }

    static int binding(String name, int oid, Map<String,String> casts) {
        if (oid == 1043) return 25;
        var type = byOid(oid);
        if (type == null || type.vendorOnly()) return oid;
        if(casts!=null)casts.put(name, type.cast);
        return type.bindingOid();
    }

    int bindingOid() { return this == INT1 || this == INT2 ? 23 : 25; }
}
