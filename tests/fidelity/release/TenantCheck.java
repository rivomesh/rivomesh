package io.github.rivomesh.hana;
import io.github.rivomesh.api.DatabaseSourceProvider.NativeSettings;
import java.sql.*;
import java.util.*;
public class TenantCheck {
    public static void main(String[] args) throws Exception {
        String password=System.getenv("FD_DB_PASSWORD");
        String url=args[0];
        Class.forName(HanaProvider.DRIVER);
        var settings=new NativeSettings("fixture",url,"SYSTEM",password,null,true,false,List.of("SALES"),Map.of(),true);
        var provider=new HanaTargetProvider();
        try(var source=new HanaSnapshotSource(new HanaProvider.Settings(settings,"HXE"),
                (d,u,n,p,o)->DriverManager.getConnection(u,n,p));
            var db=DriverManager.getConnection(url,"SYSTEM",password)){
            db.setReadOnly(true);
            if(provider.provesSeparateSource(db,"SAP_HANA"))throw new AssertionError("unsafe same-engine proof");
            try{
                source.verifySeparateDestinationDatabase(db,HanaProvider.DRIVER,url.replace("127.0.0.1","localhost"),"SYSTEM",password);
                throw new AssertionError("accepted alias");
            }catch(IllegalStateException expected){
                if(!"SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP".equals(expected.getMessage()))throw expected;
            }
            System.out.println("PASS same-tenant alias on opened JDBC connection rejected");
            if(args.length>1)try(var other=DriverManager.getConnection(args[1],"SYSTEM",password)){
                other.setReadOnly(true);
                if(!source.verifySeparateDestinationDatabase(other,HanaProvider.DRIVER,args[1],"SYSTEM",password))
                    throw new AssertionError("missing HANA identity proof");
                System.out.println("PASS distinct HANA tenant verified");
            }
        }
    }
}
