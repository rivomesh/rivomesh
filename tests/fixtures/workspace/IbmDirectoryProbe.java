import io.github.rivomesh.api.MessageDirectory.*;
import io.github.rivomesh.api.MessageSourceProvider.*;
import io.github.rivomesh.cdc.IbmMqSourceProvider;
import java.util.*;

class IbmDirectoryProbe {
    public static void main(String[] args) throws Exception {
        var provider=new IbmMqSourceProvider();
        var settings=new Settings(new Login("ibmmq://127.0.0.1:1414/QM1/DEV.APP.SVRCONN","app","test",List.of()),"test",Map.of());
        for(String invalid:List.of("SYSTEM.ADMIN","../Q","A*")){
            try { provider.explore(settings,new Request(Kind.QUEUE,invalid,0)); throw new AssertionError(); }
            catch(IllegalArgumentException expected) { if(!"MESSAGE_CURSOR_INVALID".equals(expected.getMessage())) throw expected; }
        }
        try {
            var root=provider.explore(settings,new Request(Kind.ROOT,"",0));
            if(args.length==0 || root.items().getFirst().kind()!=Kind.QUEUE_LOOKUP) throw new AssertionError();
        } catch(Failure failure) {
            if(args.length>0 || failure.problem!=Problem.SDK_UNAVAILABLE) throw failure;
        }
        System.out.println("PASS IBM directory SDK present="+(args.length>0));
    }
}
