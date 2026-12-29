package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;

final class Peer {
    public static void main(String[] args) throws Exception {
        var login=new Login("nebula://127.0.0.1:"+Integer.parseInt(args[0]),"root","nebula",null);
        try(var g=new GraphSession(login)){
            if(args[1].equals("read")){
                g.use("mirror");
                System.out.println(Codec.encode(g.rows("MATCH (v:rm_row) RETURN v.rm_row.payload AS body LIMIT 10")));
                return;
            }
            g.use("lab");
            String id=TableSchema.identity("fixture","lab","tag_person");
            if(args[1].equals("other")||args[1].equals("gap")){
                boolean gap=args[1].equals("gap");
                NebulaLive.publish(g,"head",Map.of("tableId",id,"sequence",gap?4:3,"epoch",gap?"worker":"new"));
                return;
            }
            int sequence=Integer.parseInt(args[1]);
            var before=List.of("[\"c\"]","{\"n\":1}");
            var after=List.of("[\"c\"]","{\"n\":2}");
            var changes=List.of(Map.of("op","I","after",before),Map.of("op","U","before",before,"after",after),Map.of("op","D","before",after));
            if(sequence>0)NebulaLive.publish(g,"worker-"+sequence,Map.of("tableId",id,"changes",List.of(changes.get(sequence-1))));
            NebulaLive.publish(g,"head",Map.of("tableId",id,"sequence",sequence,"epoch","worker"));
        }
    }
}
