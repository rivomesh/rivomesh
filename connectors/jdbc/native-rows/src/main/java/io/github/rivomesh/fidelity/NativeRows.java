package io.github.rivomesh.fidelity;

import io.github.rivomesh.api.FidelityProvider;
import java.sql.*;
import java.util.*;

/**
 * Product-owned SQL column contract. Inputs come from a pinned catalog inspection,
 * including modifiers, ordered type definitions and column generation expressions.
 * Never makes a table-wide claim from column metadata.
 */
public abstract class NativeRows implements FidelityProvider {
    public enum Mode { SNAPSHOT, INCREMENTAL, BOTH }
    private final String product;
    private final Set<String> dialects, routes;
    private final Map<String, JdbcImage.Kind> types;

    protected NativeRows(String product, Set<String> dialects, Set<String> routes, Map<String, JdbcImage.Kind> types) {
        this.product = product;
        this.dialects = Set.copyOf(dialects);
        this.routes = Set.copyOf(routes);
        this.types = Map.copyOf(types);
    }

    public final String product() { return product; }
    protected static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("NATIVE_ROW_" + reason);
    }
    protected static void require(boolean test, String reason) {
        if (!test) throw invalid(reason);
    }

    protected void topology(Scope scope, String route, Mode mode) {
        require(scope.topology().equals("SINGLE"), "TOPOLOGY");
    }

    protected boolean lossless(Scope from, Scope to, String source, String target) { return false; }

    @Override public final Optional<Description> describe(Scope scope) {
        if (!product.equals(scope.product()) || !dialects.contains(scope.dialect())) return Optional.empty();
        return Optional.of(new Description(1, scope, new Descriptor("CODECS", product, "native-rows-v1",
                "SQL", Map.of(), types.keySet().stream().sorted().map(type -> new Descriptor("TYPE", type, type,
                "COLUMN", Map.of(), List.of(), types.get(type).name())).toList(), "JDBC")));
    }

    protected void validate(Descriptor column) {}

    public final Descriptor column(String name, String type, String modifiers, Map<String,String> evidence) {
        require(types.containsKey(type), "UNKNOWN_TYPE");
        var params=new TreeMap<>(evidence);
        params.put("modifiers",modifiers);
        var kind=types.get(type).name();
        Descriptor result=new Descriptor("COLUMN",name,type,kind,params,List.of(),kind);
        validate(result);
        return result;
    }

    /** Exact driver names only. Drivers with aliases supply a product override or explicit catalog evidence. */
    protected String nativeName(ResultSetMetaData metadata, int index) throws SQLException {
        return metadata.getColumnTypeName(index);
    }

    public final Description inspect(Scope observed, ResultSetMetaData meta, Map<String,String> tableEvidence)
            throws SQLException {
        return inspect(observed, meta, tableEvidence, this::nativeName);
    }

    @FunctionalInterface
    protected interface ColumnType {
        String resolve(ResultSetMetaData metadata, int index) throws SQLException;
    }

    protected final Description inspect(Scope observed, ResultSetMetaData meta, Map<String,String> tableEvidence,
                                        ColumnType resolver) throws SQLException {
        require(describe(observed).isPresent(),"DIALECT");
        var fields=new ArrayList<Descriptor>();
        for(int i=1;i<=meta.getColumnCount();i++){
            var params=new TreeMap<String,String>();
            params.put("nullable",Integer.toString(meta.isNullable(i)));
            params.put("signed",Boolean.toString(meta.isSigned(i)));
            params.put("identity",Boolean.toString(meta.isAutoIncrement(i)));
            params.put("driverType",meta.getColumnTypeName(i));
            fields.add(column(meta.getColumnLabel(i),resolver.resolve(meta,i),
                meta.getPrecision(i)+","+meta.getScale(i),params));
        }
        var row=new Description(1,observed,new Descriptor("ROW",observed.stableResourceId(),
            "native-row-v1","ROW",tableEvidence,fields,"JDBC"));
        verify(row);
        return row;
    }

    private void verify(Description description) {
        require(describe(description.scope()).isPresent(), "DIALECT");
        Descriptor root=description.root();
        require(root.shape().equals("ROW") && !root.children().isEmpty(), "SHAPE");
        Set<String> names=new HashSet<>();
        for (Descriptor field : root.children()) {
            String type=field.nativeDefinition();
            require(field.shape().equals("COLUMN") && !field.name().isBlank() && names.add(field.name()), "COLUMN");
            require(types.containsKey(type), "UNKNOWN_TYPE");
            require(!field.parameters().getOrDefault("modifiers","").isBlank(), "MISSING_MODIFIERS");
            require(types.get(type).name().equals(field.encoding()) && field.logicalType().equals(field.encoding()), "CODEC");
            validate(field);
        }
    }

    @Override public final Optional<Claim> compare(Check check, Description from, Description to) {
        if (!product.equals(from.scope().product()) || !routes.contains(check.route())
                || !"ROW_IMAGE".equals(check.dimension())) return Optional.empty();
        try {
            if (!product.equals(to.scope().product())) return Optional.empty();
            topology(from.scope(),check.route(),Mode.INCREMENTAL);
            topology(to.scope(),"TARGET_APPLY",Mode.SNAPSHOT);
            Grade grade=grade(from,to);
            return Optional.of(new Claim(grade, "NATIVE_ROW_COMPARED", "", List.of()));
        } catch (IllegalArgumentException mismatch) {
            return Optional.of(new Claim(Grade.UNSUPPORTED, mismatch.getMessage(), "Reinspect both native catalogs", List.of()));
        }
    }

    // Only after lossless() approves a cross-product pair. Keep all driver evidence in the pinned plan.
    private static boolean equivalentParameters(Descriptor left, Descriptor right, boolean same) {
        var a=left.parameters();
        var b=right.parameters();
        if (same || left.nativeDefinition().equals(right.nativeDefinition())) return a.equals(b);
        if (!a.containsKey("driverType") && !b.containsKey("driverType")) return a.equals(b);
        if (!left.nativeDefinition().equals(a.get("driverType"))
                || !right.nativeDefinition().equals(b.get("driverType"))) return false;
        var mapped=new TreeMap<>(a);
        mapped.put("driverType",right.nativeDefinition());
        return mapped.equals(b);
    }

    private Grade grade(Description from, Description to) {
        verify(from);
        Scope a=from.scope(), b=to.scope();
        boolean same=product.equals(b.product());
        if (same) {
            verify(to);
            require(a.version().equals(b.version()) && a.dialect().equals(b.dialect()), "DIALECT");
        }
        var source=from.root();
        var target=to.root();
        require(source.nativeDefinition().equals(target.nativeDefinition())
                && source.encoding().equals(target.encoding()) && source.logicalType().equals(target.logicalType())
                && target.shape().equals("ROW") && source.parameters().equals(target.parameters())
                && source.children().size()==target.children().size(), "STRUCTURE");
        for(int i=0;i<source.children().size();i++){
            Descriptor left=source.children().get(i), right=target.children().get(i);
            require(same ? left.nativeDefinition().equals(right.nativeDefinition())
                    : lossless(a,b,left.nativeDefinition(),right.nativeDefinition()), "TYPE_"+left.name());
            require(left.name().equals(right.name()) && left.shape().equals(right.shape())
                    && left.logicalType().equals(right.logicalType()) && left.encoding().equals(right.encoding())
                    && equivalentParameters(left,right,same) && left.children().equals(right.children()),
                    "DEFINITION_"+left.name());
        }
        return same ? Grade.EXACT : Grade.LOSSLESS;
    }

    /** Pin a row codec only after rechecking the selected capture path and the decoder's full field list. */
    public final JdbcImage plan(String route, Mode mode, Description from, Description to,
                                NativeRows writer, List<Descriptor> decoder, boolean strict) {
        require(routes.contains(route) && mode!=null, "ROUTE");
        topology(from.scope(),route,mode);
        writer.verify(to);
        writer.topology(to.scope(),"TARGET_APPLY",Mode.SNAPSHOT);
        if(mode!=Mode.SNAPSHOT) require(from.root().children().equals(decoder), "DECODER_DRIFT");
        Grade result=grade(from,to);
        require(!strict || result==Grade.EXACT, "NOT_EXACT");
        return new JdbcImage(from,to,route,mode,result);
    }
}
