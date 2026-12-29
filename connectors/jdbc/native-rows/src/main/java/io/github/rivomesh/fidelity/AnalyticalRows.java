package io.github.rivomesh.fidelity;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import io.github.rivomesh.api.FidelityProvider;
import java.math.*;
import java.time.LocalDateTime;
import java.util.*;

/** Same-engine catalog comparison and bounded, typed business-result reconciliation.
 * Inputs are ordered JSON arrays from native projections. A row is never keyed by its sort key. */
public abstract class AnalyticalRows implements FidelityProvider {
    protected enum Kind {
        INT, UINT64, LARGEINT, DECIMAL, TEXT8, TEXT, CHAR8, BINARY, DATETIME6,
        ARRAY_INT, STRING_INT_MAP, INT_TEXT_TUPLE, INT_TEXT_STRUCT, JSON
    }
    public record Column(String name,String definition,boolean nullable) {}
    public record Layout(String model,List<String> unique,List<String> distribution,
                         String partition,String sort,String encoding) {
        public Layout {
            unique=List.copyOf(unique);
            distribution=List.copyOf(distribution);
            for(String s:List.of(model,partition,sort,encoding)) require(!s.isBlank(),"MISSING_LAYOUT");
        }
    }
    private static final ObjectMapper JSON=new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final String product,route,model;
    private final boolean keyed;
    private final Map<String,Kind> types;

    protected AnalyticalRows(String product,String route,String model,boolean keyed,Map<String,Kind> types) {
        this.product=product;
        this.route=route;
        this.model=model;
        this.keyed=keyed;
        this.types=Map.copyOf(types);
    }
    public final String product(){return product;}
    public final String route(){return route;}
    protected static void require(boolean ok,String reason){
        if(!ok)throw new IllegalArgumentException("ANALYTICAL_"+reason);
    }
    protected void validate(Layout layout,Column column) {}

    @Override public final Optional<Description> describe(Scope scope) {
        if(!scope.product().equals(product))return Optional.empty();
        var children=types.keySet().stream().sorted().map(t->new Descriptor("TYPE",t,t,types.get(t).name(),
                Map.of(),List.of(),"NATIVE")).toList();
        return Optional.of(new Description(1,scope,new Descriptor("CODECS",product,model,"ANALYTICAL",
                Map.of("route",route),children,"analytical-v1")));
    }

    private static String names(List<String> columns){
        return String.join("",columns.stream().map(c->c.length()+":"+c).toList());
    }

    /** Catalog observations, including explicit NONE for absent partition/sort definitions. */
    public final Description inspect(Scope scope,Layout layout,List<Column> columns){
        require(product.equals(scope.product()),"PRODUCT");
        require(model.equals(layout.model()),"MERGE_MODEL");
        require("UTF-8".equals(layout.encoding()),"ENCODING");
        require(!columns.isEmpty() && keyed==!layout.unique().isEmpty(),"IDENTITY");
        var seen=new HashSet<String>();
        var fields=new ArrayList<Descriptor>();
        for(var column:columns){
            require(!column.name().isBlank() && seen.add(column.name()),"COLUMN");
            require(types.containsKey(column.definition()),"TYPE");
            require(!column.nullable() || !layout.unique().contains(column.name()),"NULLABLE_KEY");
            validate(layout,column);
            fields.add(new Descriptor("COLUMN",column.name(),column.definition(),types.get(column.definition()).name(),
                    Map.of("nullable",Boolean.toString(column.nullable())),List.of(),"NATIVE"));
        }
        for(var keys:List.of(layout.unique(),layout.distribution()))
            require(seen.containsAll(keys) && new HashSet<>(keys).size()==keys.size(),"KEY");
        if(keyed)require(!layout.distribution().isEmpty() && layout.unique().containsAll(layout.distribution()),"DISTRIBUTION");
        return new Description(1,scope,new Descriptor("TABLE",product,model,"BUSINESS_ROWS",
                Map.of("unique",names(layout.unique()),"distribution",names(layout.distribution()),
                        "partition",layout.partition(),"sort",layout.sort(),"charset",layout.encoding()),fields,"analytical-v1"));
    }

    private static List<String> parseNames(String encoded) {
        var result=new ArrayList<String>();
        for(int i=0;i<encoded.length();){
            int split=encoded.indexOf(':',i);
            require(split>i,"KEY");
            int size=Integer.parseInt(encoded.substring(i,split));
            i=split+1;
            require(size>0 && size<=encoded.length()-i,"KEY");
            result.add(encoded.substring(i,i+size));
            i+=size;
        }
        return result;
    }

    private void validate(Description observed){
        var root=observed.root();
        var p=root.parameters();
        var layout=new Layout(root.nativeDefinition(),parseNames(p.get("unique")),parseNames(p.get("distribution")),
                p.get("partition"),p.get("sort"),p.get("charset"));
        var columns=root.children().stream().map(c->new Column(c.name(),c.nativeDefinition(),
                Boolean.parseBoolean(c.parameters().get("nullable")))).toList();
        require(inspect(observed.scope(),layout,columns).equals(observed),"DESCRIPTOR");
    }

    @Override public final Optional<Claim> compare(Check check,Description a,Description b){
        if(!route.equals(check.route()) || !"BUSINESS_ROWS".equals(check.dimension())
                || !product.equals(a.scope().product()))return Optional.empty();
        try {
            validate(a);
            validate(b);
            require(a.scope().version().equals(b.scope().version()) && a.scope().dialect().equals(b.scope().dialect())
                    && a.scope().topology().equals(b.scope().topology()),"ENVIRONMENT");
            require(a.root().equals(b.root()),"LAYOUT_DRIFT");
            return Optional.of(new Claim(Grade.CONDITIONAL,"ANALYTICAL_READBACK_REQUIRED",
                    "Compare complete business queries after merge",List.of("POST_MERGE_MULTISET")));
        } catch(IllegalArgumentException|NullPointerException invalid){
            return Optional.of(new Claim(Grade.UNSUPPORTED,"ANALYTICAL_INCOMPATIBLE","Reinspect both tables",List.of()));
        }
    }

    public final Plan plan(String capture,Description source,Description target){
        var check=new Check(capture,"*","PLAN","BUSINESS_ROWS");
        require(compare(check,source,target).map(c->c.grade()==Grade.CONDITIONAL).orElse(false),"INCOMPATIBLE");
        return new Plan(source,target);
    }

    /** Ordered, complete operations within one published transaction. */
    public enum Operation { INSERT,UPDATE,DELETE }
    public record Change(Operation operation,String before,String after) {}

    public final class Plan {
        private final Description source,target;
        private Plan(Description source,Description target){this.source=source;this.target=target;}
        public void check(String capture,Description from,Description to){
            require(route.equals(capture)&&source.equals(from)&&target.equals(to),"PLAN_DRIFT");
        }
        public String encode(String row){
            JsonNode input;
            try { input=JSON.readTree(row); }
            catch(java.io.IOException failure){throw new IllegalArgumentException("ANALYTICAL_FRAME");}
            var fields=source.root().children();
            require(input!=null && input.isArray() && input.size()==fields.size(),"WIDTH");
            var result=JSON.createArrayNode();
            for(int i=0;i<fields.size();i++){
                var field=fields.get(i);
                var value=input.get(i);
                if(value.isNull()){
                    require(Boolean.parseBoolean(field.parameters().get("nullable")),"NULL");
                    result.addNull();
                }else result.add(normalize(types.get(field.nativeDefinition()),value));
            }
            return result.toString();
        }

        /** Derive the expected business view before publishing a bounded slice.
         * One delete consumes exactly one old image, even if a sort key repeats.
         * The caller owns the transaction watermark and receipt. */
        public List<String> project(Iterable<String> baseline,List<Change> changes){
            var counts=new LinkedHashMap<String,Integer>();
            for(String row:baseline)counts.merge(encode(row),1,Math::addExact);
            checkIdentity(counts);
            for(Change change:changes){
                require(change.operation()!=null
                        && (change.before()==null)==(change.operation()==Operation.INSERT)
                        && (change.after()==null)==(change.operation()==Operation.DELETE),"INCOMPLETE_IMAGE");
                if(change.before()!=null)consume(counts,encode(change.before()));
                if(change.after()!=null)counts.merge(encode(change.after()),1,Math::addExact);
            }
            checkIdentity(counts);
            var rows=new ArrayList<String>();
            counts.forEach((row,count)->rows.addAll(Collections.nCopies(count,row)));
            return List.copyOf(rows);
        }

        // Uniqueness applies at committed boundaries. A sort key alone never implies it.
        private void checkIdentity(Map<String,Integer> counts){
            if(!keyed)return;
            var names=parseNames(source.root().parameters().get("unique"));
            var columns=source.root().children().stream().map(Descriptor::name).toList();
            var indexes=names.stream().map(columns::indexOf).toList();
            var seen=new HashSet<List<JsonNode>>();
            for(var entry:counts.entrySet()){
                JsonNode row;
                try { row=JSON.readTree(entry.getKey()); }
                catch(java.io.IOException failure){throw new IllegalArgumentException("ANALYTICAL_FRAME");}
                require(entry.getValue()==1 && seen.add(indexes.stream().map(i->row.get(i)).toList()),"DUPLICATE_IDENTITY");
            }
        }

        private void consume(Map<String,Integer> counts,String key){
            int count=counts.getOrDefault(key,0);
            require(count>0,"EXTRA_OR_CHANGED");
            if(count==1)counts.remove(key);else counts.put(key,count-1);
        }

        /** Supply complete results for the same bounded slice and committed watermark. */
        public void verify(Iterable<String> expected,Iterable<String> actual){
            Map<String,Integer> bag=new HashMap<>();
            for(var row:expected)bag.merge(encode(row),1,Math::addExact);
            checkIdentity(bag);
            for(var row:actual)consume(bag,encode(row));
            require(bag.isEmpty(),"MISSING_OR_MERGED");
        }
    }

    private static JsonNode normalize(Kind kind,JsonNode value){
        switch(kind){
            case INT, UINT64, LARGEINT -> {
                require(value.isIntegralNumber(),"INTEGER");
                BigInteger n=value.bigIntegerValue();
                require(switch(kind){
                    case INT -> n.bitLength()<=31;
                    case UINT64 -> n.signum()>=0 && n.bitLength()<=64;
                    default -> n.bitLength()<=127;
                },"RANGE");
            }
            case DECIMAL -> {
                require(value.isNumber(),"DECIMAL");
                var n=value.decimalValue();
                require(n.scale()<=2 && n.scale()>=-10 && n.precision()-n.scale()<=10,"PRECISION");
                return DecimalNode.valueOf(n.setScale(2));
            }
            case TEXT, TEXT8, CHAR8, BINARY, DATETIME6 -> {
                require(value.isTextual(),"TEXT");
                String s=value.textValue();
                require(java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(s),"ENCODING");
                int length=s.codePointCount(0,s.length());
                if(kind==Kind.TEXT8)require(length<=8,"WIDTH");
                if(kind==Kind.CHAR8)require(length==8,"PADDING");
                if(kind==Kind.BINARY)require(Base64.getDecoder().decode(s).length<=8 && Base64.getEncoder().encodeToString(Base64.getDecoder().decode(s)).equals(s),"BINARY");
                if(kind==Kind.DATETIME6){
                    require(s.matches("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]{6}"),"TIME");
                    try{LocalDateTime.parse(s.replace(' ','T'));}catch(java.time.DateTimeException e){throw new IllegalArgumentException("ANALYTICAL_TIME");}
                }
            }
            case ARRAY_INT -> {
                require(value.isArray(),"ARRAY");
                for(var n:value)if(!n.isNull())normalize(Kind.INT,n);
            }
            case STRING_INT_MAP -> {
                require(value.isObject(),"MAP");
                var sorted=JSON.createObjectNode();
                var keys=new TreeSet<String>();
                value.fieldNames().forEachRemaining(keys::add);
                for(String k:keys)sorted.set(k,normalize(Kind.INT,value.get(k)));
                return sorted;
            }
            case INT_TEXT_TUPLE, INT_TEXT_STRUCT -> {
                boolean tuple=kind==Kind.INT_TEXT_TUPLE;
                require(value.size()==2 && (tuple?value.isArray():value.isObject() && value.has("n") && value.has("s")),"RECORD");
                var n=normalize(Kind.INT,tuple?value.get(0):value.get("n"));
                var s=normalize(Kind.TEXT,tuple?value.get(1):value.get("s"));
                if(!tuple){var record=JSON.createObjectNode();record.set("n",n);record.set("s",s);return record;}
            }
            case JSON -> require(value.isObject()||value.isArray(),"JSON");
        }
        return value;
    }
}
