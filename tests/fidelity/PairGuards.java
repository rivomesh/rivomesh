package io.github.rivomesh.cdc;

public class PairGuards {
    static void reject(Runnable operation){
        try {operation.run();}
        catch(IllegalArgumentException|IllegalStateException expected){return;}
        throw new AssertionError("incompatible image accepted");
    }
    public static void main(String[] args)throws Exception{
        var definition=Codec.JSON.readTree("""
            {"mappings":{"properties":{"tag":{"type":"keyword"}}},
             "settings":{"index":{"analysis":{"analyzer":{"custom":{"type":"standard"}}}}}}
            """);
        var spec=SearchDefinition.read(definition);
        spec.verify(definition);
        var changed=Codec.JSON.readTree(definition.toString().replace("keyword","text"));
        reject(()->spec.verify(changed));
        reject(()->spec.verify(Codec.JSON.createObjectNode().set("mappings",definition.get("mappings"))));
        reject(()->SearchDefinition.key(true,"id",null));
        var layout=QdrantLayout.parse(Codec.JSON.readTree("{\"vectors\":{\"size\":3,\"distance\":\"Dot\"}}"));
        var wrong=Codec.JSON.readTree("[1,2]");
        reject(()->layout.validate(wrong));
        for(String option:new String[]{"\"distance\":\"Cosine\"","\"distance\":\"Dot\",\"datatype\":\"float16\""}) {
            var invalid=Codec.JSON.readTree("{\"vectors\":{\"size\":3,"+option+"}}");
            reject(()->QdrantLayout.parse(invalid));
        }
        if(QdrantLayout.same(Codec.JSON.readTree("{\"indices\":[16777216]}"),Codec.JSON.readTree("{\"indices\":[16777217]}")))
            throw new AssertionError("rounded sparse index");
        for(int type:new int[]{6,7,255}){
            byte[] bytes=new byte[14];bytes[0]=(byte)type;
            reject(()->RedisNativeKeys.validateDump(bytes));
        }
        System.out.println("PASS search/vector/Redis guards");
    }
}
