package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

/** Only invoked by nebula.sh against the isolated lab and mirror spaces. */
final class GraphPeer {
    public static void main(String[] args) throws Exception {
        var login=new Login("nebula://127.0.0.1:"+Integer.parseInt(args[0]),"root","nebula",null);
        try(var g=new GraphSession(login)){
            if(args[1].equals("read")){
                g.use("mirror");
                System.out.println(Codec.encode(List.of(
                    g.rows("MATCH (v:person) RETURN id(v) AS vid,v.person.name,v.person.age ORDER BY vid LIMIT 10"),
                    g.rows("MATCH ()-[e:knows]->() RETURN src(e) AS s,dst(e) AS d,rank(e) AS r,e.label ORDER BY s,d,r LIMIT 10"))));
                return;
            }
            int sequence=Integer.parseInt(args[1]);
            if(sequence==0){
                g.use("mirror");
                g.run("DROP TAG rm_row");
                g.run("CREATE TAG person(name string, age int)");
                g.run("CREATE EDGE knows(label string)");
                Seed.await(()->GraphReplica.inspect(g,"mirror",false));
            }
            g.use("lab");
            String id=TableSchema.identity("fixture","lab","tag_person");
            var replica=GraphReplica.inspect(g,"lab",true);
            var before=replica.snapshot(login,"lab");
            switch(sequence){
                case 0 -> g.run("INSERT EDGE knows(label) VALUES \"a\"->\"b\"@0:(\"parallel\"),\"a\"->\"a\"@-1:(\"loop\")");
                case 1 -> g.run("INSERT VERTEX person(name,age) VALUES \"b\":(\"new\",22)");
                case 2 -> g.run("DELETE VERTEX \"b\" WITH EDGE");
                case 3 -> {
                    g.run("INSERT VERTEX person(name,age) VALUES \"b\":(\"Bob\",42)");
                    g.run("INSERT EDGE knows(label) VALUES \"a\"->\"b\"@1:(\"knows\"),\"a\"->\"b\"@0:(\"parallel\")");
                }
                default -> throw new IllegalArgumentException();
            }
            if(sequence>0){
                var after=replica.snapshot(login,"lab");
                var update=Map.of("op","U","before",before,"after",after);
                NebulaLive.publish(g,"worker-"+sequence,Map.of("tableId",id,"changes",List.of(update)));
            }
            NebulaLive.publish(g,"head",Map.of("tableId",id,"sequence",sequence,"epoch","worker"));
        }
    }
}
