import io.github.rivomesh.api.MessageDirectory.*;
import io.github.rivomesh.api.MessageDirectory;
import io.github.rivomesh.api.MessageSourceProvider.*;
import io.github.rivomesh.cdc.*;
import java.util.*;

public class BrokerDirectoryProbe {
    public static void main(String[] args) throws Exception {
        String product=args[0], host="127.0.0.1:"+args[1], pass=System.getenv("TEST_SECRET");
        MessageDirectory provider;
        Settings settings;
        switch(product) {
            case "classic" -> {
                provider=new ClassicSourceProvider();
                settings=new Settings(new Login("activemq://127.0.0.1:61616","admin",pass,List.of()),"fixture",
                    Map.of("adminUrl","http://"+host+"/api/jolokia","brokerName","rivomesh-core"));
            }
            case "artemis" -> {
                provider=new ArtemisSourceProvider();
                settings=new Settings(new Login("artemis://"+host,"rivomesh",pass,List.of()),"fixture",
                    Map.of("brokerName","rivomesh-artemis"));
            }
            default -> {
                provider=new RocketSourceProvider();
                settings=new Settings(new Login("rocketmq://"+host,"","",List.of()),"fixture",
                    Map.of("broker","rivomesh-broker","cluster","RivomeshTest"));
            }
        }
        var page=provider.explore(settings,new Request(Kind.ROOT,"",0));
        var entry=page.items().stream().filter(i->i.name().equals("Orders")).findFirst()
            .orElseThrow(()->new AssertionError(page));
        var detail=provider.explore(settings,new Request(entry.kind(),entry.name(),0));
        var fields=detail.items().getFirst().fields();
        if (!entry.expandable() || (product.equals("rocket")
            ? !"2".equals(fields.get("readQueues")) || !"3".equals(fields.get("writeQueues"))
            : !"0".equals(fields.get("messages")) || !"0".equals(fields.get("consumers"))))
            throw new AssertionError(detail);
        try {
            provider.explore(settings,new Request(Kind.QUEUE,"../bad",0));
            throw new AssertionError();
        } catch(IllegalArgumentException expected) {}
        System.out.println("PASS "+product+" "+fields);
    }
}
