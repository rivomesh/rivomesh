package io.github.rivomesh.cdc;

import java.util.List;
import io.github.rivomesh.cdc.OpenSearchWorkspaceChange.Patch;

public class SearchChangeProbe {
    public static void main(String[] args) throws Exception {
        var api=new OpenSearchHttp(args[0],"fixture_editor",System.getenv("GRID_EDITOR"));
        var uuid=api.json("GET","/fixture",null).at("/fixture/settings/index/uuid").asText();
        var row=api.json("GET","/fixture/_doc/0",null);
        var a=new Patch("0",row.get("_seq_no").longValue(),row.get("_primary_term").longValue(),"text","edited");
        var b=new Patch("1",999999,1,"text","stale");
        var receipt=OpenSearchWorkspaceChange.update(api,"fixture",uuid,List.of(a,b));
        if(receipt.size()!=2||receipt.get(0).status()!=200||receipt.get(1).status()!=409
                ||!"edited".equals(api.json("GET","/fixture/_doc/0",null).at("/_source/text").asText())
                ||!"short".equals(api.json("GET","/fixture/_doc/1",null).at("/_source/text").asText()))
            throw new AssertionError(receipt);
        System.out.println("PASS OpenSearch conditional partial success with ordered item receipts");
    }
}
