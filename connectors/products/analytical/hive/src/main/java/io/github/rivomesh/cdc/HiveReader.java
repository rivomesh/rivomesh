package io.github.rivomesh.cdc;

import io.github.rivomesh.AnalyticalReader;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import java.util.*;

public final class HiveReader extends AnalyticalReader {
    @Override public boolean supportsSameProductApply() { return true; }

    public HiveReader(){super("HIVE","jdbc:hive2://",10000,"",null);}
    @Override protected String stringLiteral(String hex){return "decode(unhex('"+hex+"'),'UTF-8')";}
    @Override protected List<QueryTable> discover(Endpoint e,String table)throws Exception{
        var login=new Login(url(e),e.login(),e.credential(),null);
        var names=table!=null?List.of(table):HiveCatalog.tablePage(login,e.database(),null,12)
                .items().stream().map(i->i.name()).filter(AnalyticalReader::identifier).toList();
        var result=new ArrayList<QueryTable>();
        for(String name:names){
            var relation=HiveCatalog.describe(login,e.database(),name,false);
            if(!Set.of("MANAGED_TABLE","EXTERNAL_TABLE").contains(relation.type()))continue;
            var columns=relation.columns().stream().map(c->column(c.name(),c.nativeType())).filter(Objects::nonNull).toList();
            result.add(new QueryTable(e.database(),name,columns));
        }
        return result;
    }
    @Override protected List<List<String>> execute(Endpoint e,String sql,int limit)throws Exception{
        return query(e,sql,limit,4);
    }
    @Override protected List<List<String>> executeFeed(Endpoint e,String sql,int limit)throws Exception{
        return query(e,sql,limit,120);
    }
    private List<List<String>> query(Endpoint e,String sql,int limit,int seconds)throws Exception{
        try(var client=new HiveSqlClient(url(e),e.login(),e.credential(),seconds,32768,1024*1024)){
            return client.runStatement(sql,(result,count)->rows(result,limit));
        }
    }
}
