import io.github.rivomesh.fidelity.AnalyticalRows;
import io.github.rivomesh.fidelity.AnalyticalRows.*;
import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import java.util.*;
import java.nio.file.*;

public class BusinessViews {
    static final Map<String,AnalyticalRows> installed=new HashMap<>();
    static {
        for(var p:ServiceLoader.load(FidelityProvider.class))
            if(p instanceof AnalyticalRows a && installed.put(a.product(),a)!=null)throw new AssertionError(a.product());
        assert installed.size()==7;
    }
    record Fixture(String product,String version,String model,String types,String row,String next,String sparse) {}
    static final List<Fixture> fixtures=List.of(
        new Fixture("GREENPLUM","6.25.3","HEAP","integer;numeric(12,2);integer[]",
                "[1,9999999999.99,[1,null,-3]]","[1,-0.01,[]]","[2,null,null]"),
        new Fixture("CLOUDBERRY","2.2.0-incubating","HEAP","integer;character varying(8);numeric(12,2)",
                "[1,\"中文\",9999999999.99]","[1,\"\",-0.01]","[2,null,null]"),
        new Fixture("CLICKHOUSE","25.8.33.6","MergeTree","UInt64;DateTime64(6);Nullable(String);Array(Nullable(Int32));Map(String, Int32);Tuple(Int32, String);LowCardinality(String)",
                "[18446744073709551615,\"2026-12-29 00:00:00.000009\",\"x\",[1,null],{\"a\":1},[2,\"文\"],\"c\"]",
                "[18446744073709551615,\"2026-12-29 00:00:00.000009\",null,[],{},[3,\"\"],\"d\"]",
                "[2,\"2026-12-29 00:00:00.000000\",null,[],{},[0,\"\"],\"\"]"),
        new Fixture("DORIS","4.1.6","DUPLICATE KEY","LARGEINT;DECIMAL(12,2);ARRAY<INT>;MAP<STRING,INT>;STRUCT<n:INT,s:STRING>",
                "[170141183460469231731687303715884105727,9999999999.99,[1,null],{\"k\":4},{\"n\":3,\"s\":\"文\"}]",
                "[170141183460469231731687303715884105727,-0.01,[],{},{\"n\":1,\"s\":\"\"}]","[2,null,null,null,null]"),
        new Fixture("STARROCKS","simulation-1","DUPLICATE KEY","LARGEINT;DECIMAL(12,2);ARRAY<INT>;JSON",
                "[-170141183460469231731687303715884105728,9999999999.99,[1,null],{\"k\":9007199254740993}]",
                "[-170141183460469231731687303715884105728,-0.01,[],{}]","[2,null,null,null]"),
        new Fixture("HIVE","simulation-1","ORC","INT;DECIMAL(12,2);ARRAY<INT>;MAP<STRING,INT>;STRUCT<n:INT,s:STRING>;STRING",
                "[1,9999999999.99,[1,null],{\"k\":4},{\"n\":3,\"s\":\"文\"},\"p1\"]",
                "[1,-0.01,[],{},{\"n\":1,\"s\":\"\"},\"p1\"]","[2,null,null,null,null,\"p2\"]"),
        new Fixture("GBASE_8A","simulation-1","EXPRESS","INT;DECIMAL(12,2);CHAR(8);VARBINARY(8);TIMESTAMP(6)",
                "[1,9999999999.99,\"文       \",\"/wAA\",\"2026-12-29 00:00:00.000009\"]",
                "[1,-0.01,\"x       \",\"AA==\",\"2026-12-29 00:00:00.000010\"]","[2,null,null,null,null]")
    );
    static void reject(Runnable r){
        try{r.run();throw new AssertionError("expected rejection");}
        catch(IllegalArgumentException ok){assert ok.getMessage().startsWith("ANALYTICAL_"):ok;}
    }
    static Plan plan(Fixture f){return plan(f,"other_partition");}
    static Plan plan(Fixture f,String differentPartition){
        var p=installed.get(f.product);
        boolean heap=f.model.equals("HEAP"),ch=f.product.equals("CLICKHOUSE"),hive=f.product.equals("HIVE");
        var types=f.types.split(";");
        var columns=new ArrayList<Column>();
        for(int i=0;i<types.length;i++)
            columns.add(new Column(i==0?"id":"v"+i,types[i],ch?i==2:i>0 && !(hive && i==5)));
        var unique=heap?List.of("id"):List.<String>of();
        var dist=hive||ch?List.<String>of():List.of("id");
        var layout=new Layout(f.model,unique,dist,hive?"v5":"NONE",ch||f.model.startsWith("DUPLICATE")?"id":"NONE","UTF-8");
        var from=new Scope(f.product,f.version,f.product,"SINGLE","origin","1");
        var to=new Scope(f.product,f.version,f.product,"SINGLE","destination","1");
        var a=p.inspect(from,layout,columns);
        var b=p.inspect(to,layout,columns);
        var route=heap?"TRANSACTIONAL_OUTBOX":"APPEND_FEED";
        assert p.compare(new Check(route,"*","PLAN","BUSINESS_ROWS"),a,b).orElseThrow().grade()==Grade.CONDITIONAL;
        var plan=p.plan(route,a,b);
        reject(()->p.plan("wrong",a,b));
        reject(()->p.inspect(to,new Layout("AGGREGATE KEY",unique,dist,layout.partition(),layout.sort(),"UTF-8"),columns));
        reject(()->p.inspect(to,new Layout(f.model,unique,dist,layout.partition(),layout.sort(),"LATIN1"),columns));
        if(heap)reject(()->p.inspect(to,new Layout(f.model,unique,List.of("v1"),layout.partition(),layout.sort(),"UTF-8"),columns));
        var drift=p.inspect(to,new Layout(f.model,unique,dist,differentPartition,layout.sort(),"UTF-8"),columns);
        reject(()->p.plan(route,a,drift));
        reject(()->plan.check(route,a,drift));
        var bad=new ArrayList<>(columns);
        bad.set(2,new Column("v2","VARCHAR(500)",true));
        reject(()->p.inspect(to,layout,bad));
        return plan;
    }
    static void exercise(Fixture f){
        var p=plan(f);
        for(String row:List.of(f.row,f.next,f.sparse))assert p.encode(p.encode(row)).equals(p.encode(row));
        var start=f.model.equals("HEAP")?List.of(f.row):List.of(f.row,f.row);
        if(f.model.equals("HEAP")){
            reject(()->p.project(start,List.of(new Change(Operation.INSERT,null,f.next))));
            reject(()->p.verify(List.of(f.row,f.next),List.of(f.row,f.next)));
        }
        var end=p.project(start,List.of(new Change(Operation.INSERT,null,f.sparse),
                new Change(Operation.UPDATE,f.row,f.next),new Change(Operation.DELETE,f.sparse,null)));
        p.verify(f.model.equals("HEAP")?List.of(f.next):List.of(f.next,f.row),end);
        reject(()->p.project(start,List.of(new Change(Operation.UPDATE,null,f.next))));
        reject(()->p.project(start,List.of(new Change(Operation.DELETE,f.sparse,null))));
        reject(()->p.verify(List.of(f.row,f.row),List.of(f.row)));
        reject(()->p.verify(List.of(f.row,f.next),List.of(f.next,f.next)));
        if(f.next.contains("[]")){
            reject(()->p.encode(f.next.replace("[]","\"[]\"")));
            reject(()->p.verify(List.of(f.next),List.of(f.next.replace("[]","null"))));
        }
        if(f.row.contains("9999999999.99"))reject(()->p.encode(f.row.replace("9999999999.99","1.001")));
        if(f.product.equals("CLICKHOUSE"))reject(()->p.encode(f.row.replace("615,","616,")));
        if(f.product.equals("GBASE_8A"))reject(()->p.encode(f.row.replace("文       ","文")));
        System.out.println("PASS "+f.product+" snapshot, I/U/D, post-merge counts and model guards");
    }
    public static void main(String[] args)throws Exception{
        if(args.length==0){fixtures.forEach(BusinessViews::exercise);return;}
        var f=fixtures.stream().filter(x->x.product.equals(args[0])).findFirst().orElseThrow();
        if(args.length==4 && args[3].equals("DATETIME") && f.product.equals("GBASE_8A"))
            f=new Fixture(f.product,"9.5.3.28.12509af275af",f.model,f.types.replace("TIMESTAMP(6)","DATETIME"),
                    f.row,f.next,f.sparse);
        else if(args.length!=3)throw new IllegalArgumentException("unexpected native model");
        var plan=plan(f);
        var rows=Files.readAllLines(Path.of(args[1]));
        var expected=f.model.equals("HEAP")?List.of(f.row,f.sparse):List.of(f.row,f.row,f.sparse);
        switch(args[2]){
            case "encode" -> {plan.verify(expected,rows);for(String row:rows)System.out.println(plan.encode(row));}
            case "native-roundtrip" -> {
                var encoded=rows.stream().map(plan::encode).toList();
                plan.verify(rows,encoded);
                encoded.forEach(System.out::println);
            }
            case "partition" -> {assert rows.size()==1;plan(f,rows.getFirst());}
            case "verify" -> plan.verify(expected,rows);
            case "reject" -> reject(()->plan.verify(expected,rows));
            default -> throw new AssertionError();
        }
    }
}
