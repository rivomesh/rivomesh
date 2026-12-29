package io.github.rivomesh.fidelity;

import io.github.rivomesh.api.FidelityProvider.*;
import java.math.BigDecimal;
import java.sql.*;
import java.time.*;
import java.util.*;
import static io.github.rivomesh.fidelity.NativeRows.require;

/** Lossless wire values for parameterized statements. Null is SQL NULL. Caller owns transaction and receipts. */
public final class JdbcImage {
    public enum Kind { INTEGER, DECIMAL, TEXT, BYTES, LOCAL, OFFSET, UUID, CLOB, PG_TEXT, JSON_BYTES, INT_ARRAY, LOCAL_TEXT }
    private final Description source, target;
    private final String route;
    private final NativeRows.Mode mode;
    private final Grade grade;
    private final List<Descriptor> fields;

    JdbcImage(Description source, Description target, String route, NativeRows.Mode mode, Grade grade) {
        this.source=source;
        this.target=target;
        this.route=route;
        this.mode=mode;
        this.grade=grade;
        this.fields=source.root().children();
    }
    public Grade grade(){ return grade; }
    public void check(Description reader, Description writer, String capture, NativeRows.Mode current) {
        require(source.equals(reader) && target.equals(writer) && route.equals(capture) && mode==current, "PLAN_DRIFT");
    }
    /** Force server-side text before pgJDBC switches a warmed statement to binary arrays.
     * Decoding an array into a Java array would silently discard the lower bound. */
    public String selectList() {
        if(fields.stream().noneMatch(f->f.encoding().equals("PG_TEXT")))return "*";
        var sql=new StringJoiner(",");
        for(Descriptor f:fields){
            String name="\""+f.name().replace("\"","\"\"")+"\"";
            sql.add(f.encoding().equals("PG_TEXT")?"CAST("+name+" AS text) AS "+name:name);
        }
        return sql.toString();
    }

    public List<String> read(ResultSet rows) throws SQLException {
        var meta=rows.getMetaData();
        require(meta.getColumnCount()==fields.size(), "WIDTH");
        List<String> result=new ArrayList<>();
        for(int i=1;i<=fields.size();i++) {
            Descriptor field=fields.get(i-1);
            require(meta.getColumnLabel(i).equals(field.name()), "ORDER");
            String value=switch(Kind.valueOf(field.encoding())) {
                case BYTES, JSON_BYTES -> {
                    byte[] bytes=rows.getBytes(i);
                    yield bytes==null?null:Base64.getEncoder().encodeToString(bytes);
                }
                case PG_TEXT -> {
                    require(meta.getColumnType(i)!=Types.ARRAY,"ARRAY_TEXT_PROJECTION_REQUIRED");
                    yield rows.getString(i);
                }
                case INTEGER, DECIMAL -> Objects.toString(rows.getBigDecimal(i),null);
                // Preserve fractional seconds on legacy JDBC drivers that truncate Timestamp binds.
                case LOCAL_TEXT -> {
                    String text=rows.getString(i);
                    yield text==null ? null : LocalDateTime.parse(text.replace(' ','T')).toString();
                }
                case LOCAL -> Objects.toString(rows.getObject(i,LocalDateTime.class),null);
                case OFFSET -> Objects.toString(rows.getObject(i,OffsetDateTime.class),null);
                case CLOB -> {
                    Clob lob=rows.getClob(i);
                    if(lob==null) yield null;
                    try {
                        int length=Math.toIntExact(lob.length());
                        String content=lob.getSubString(1,length);
                        require(content.length()==length,"LOB_TRUNCATED");
                        yield content;
                    } finally { lob.free(); }
                }
                case INT_ARRAY -> {
                    Array array=rows.getArray(i);
                    if(array==null) yield null;
                    try {
                        var join=new StringJoiner(",");
                        for(Object n:(Object[])array.getArray())join.add(n==null?"NULL":Integer.valueOf(n.toString()).toString());
                        yield join.toString();
                    } finally { array.free(); }
                }
                default -> rows.getString(i);
            };
            result.add(value);
        }
        return Collections.unmodifiableList(result);
    }

    /** Bind a complete image in catalog order, omitting generated columns only on apply. */
    public int bind(PreparedStatement out, List<String> values, int first) throws SQLException {
        require(values.size()==fields.size(),"INCOMPLETE");
        int index=first;
        for(int i=0;i<fields.size();i++){
            Descriptor field=fields.get(i);
            if(field.parameters().containsKey("generated"))continue;
            String v=values.get(i);
            int p=index++;
            if(v==null){out.setObject(p,null);continue;}
            switch(Kind.valueOf(field.encoding())){
                case INTEGER -> out.setLong(p,new BigDecimal(v).longValueExact());
                case DECIMAL -> out.setBigDecimal(p,new BigDecimal(v));
                case TEXT -> out.setString(p,v);
                case CLOB -> out.setCharacterStream(p,new java.io.StringReader(v),v.length());
                case BYTES, JSON_BYTES -> out.setBytes(p,Base64.getDecoder().decode(v));
                case UUID -> out.setObject(p,java.util.UUID.fromString(v));
                case LOCAL_TEXT -> out.setString(p,LocalDateTime.parse(v)
                    .format(java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME).replace('T',' '));
                case LOCAL -> out.setObject(p,LocalDateTime.parse(v));
                case OFFSET -> out.setObject(p,OffsetDateTime.parse(v));
                case PG_TEXT -> out.setObject(p,v,Types.OTHER);
                case INT_ARRAY -> {
                    String[] items=v.isEmpty()?new String[0]:v.split(",",-1);
                    Integer[] array=new Integer[items.length];
                    for(int k=0;k<items.length;k++) if(!"NULL".equals(items[k]))array[k]=Integer.valueOf(items[k]);
                    out.setObject(p,array);
                }
            }
        }
        return index;
    }

    private List<String> current(PreparedStatement byKey) throws SQLException {
        try(var rows=byKey.executeQuery()){
            if(!rows.next())return null;
            var image=read(rows);
            require(!rows.next(),"NON_UNIQUE_KEY");
            return image;
        }
    }

    /** Caller binds the stable key on the probe and DML. Use a dedicated writer or a locking probe.
     * Roll back to the statement boundary on a changed before-image or lossy server conversion. */
    public boolean apply(PreparedStatement byKey, PreparedStatement mutation, List<String> before,
                         List<String> after) throws SQLException {
        var db=mutation.getConnection();
        require(!db.getAutoCommit() && db==byKey.getConnection(),"TRANSACTION_REQUIRED");
        require(before!=null || after!=null,"EMPTY_CHANGE");
        if(before!=null)require(before.size()==fields.size(),"INCOMPLETE_BEFORE");
        if(after!=null)require(after.size()==fields.size(),"INCOMPLETE_AFTER");
        var seen=current(byKey);
        if(Objects.equals(seen,after))return false;
        require(Objects.equals(seen,before),"STALE_BEFORE");
        Savepoint cut=db.setSavepoint();
        try {
            require(mutation.executeUpdate()==1,"ROW_COUNT");
            require(Objects.equals(current(byKey),after),"READBACK_MISMATCH");
            try { db.releaseSavepoint(cut); }
            catch(SQLFeatureNotSupportedException unsupported) { /* Released at commit by this driver. */ }
            return true;
        } catch(SQLException|RuntimeException failure) {
            try {db.rollback(cut);} catch(SQLException cleanup){failure.addSuppressed(cleanup);}
            throw failure;
        }
    }
}
