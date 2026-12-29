package io.github.rivomesh.cdc;

import io.github.rivomesh.AnalyticalReader;
import io.github.rivomesh.api.AnalyticalTargetProvider.Login;
import java.util.*;

public final class ClickHouseReader extends AnalyticalReader {
    @Override public boolean supportsSameProductApply() { return true; }

    public ClickHouseReader(){super("CLICKHOUSE","http://",8123,"","default");}
    @Override public Address address(String url){
        boolean tls=url!=null&&url.startsWith("https://");
        if(tls)url="http://"+url.substring(8);
        if(url!=null&&url.startsWith("jdbc:clickhouse://"))url="http://"+url.substring("jdbc:clickhouse://".length());
        var a=super.address(url);
        if(!tls)return a;
        return new Address(a.host(),url.substring(7).split("/",2)[0].contains(":")?a.port():8443,a.database(),"verify-full");
    }
    private Login login(Endpoint e){
        return new Login(("verify-full".equals(e.sslMode())?"https://":"http://")+e.host()+":"+e.port(),e.login(),e.credential());
    }
    @Override protected String text(String name,int max){return "substringUTF8(toString("+name+"),1,"+max+")";}
    @Override protected List<QueryTable> discover(Endpoint e,String table)throws Exception{
        String sql="SELECT table,name,type FROM system.columns WHERE database='"+e.database()+"'"
                +(table==null?"":" AND table='"+table+"'")
                +" AND table IN (SELECT name FROM system.tables WHERE database='"+e.database()
                +"' AND (endsWith(engine,'MergeTree') OR engine IN ('Log','TinyLog','Memory')))"
                +" ORDER BY table,position LIMIT 2048";
        var columns=new LinkedHashMap<String,List<Column>>();
        try(var client=ClickHouseCatalog.connect(login(e))){
            for(var row:client.query(sql).path("data")){
                var col=column(row.get(1).asText(),row.get(2).asText());
                if(col!=null)columns.computeIfAbsent(row.get(0).asText(),k->new ArrayList<>()).add(col);
            }
        }
        return columns.entrySet().stream().map(x->new QueryTable(e.database(),x.getKey(),List.copyOf(x.getValue()))).toList();
    }
    @Override protected List<List<String>> execute(Endpoint e,String sql,int limit)throws Exception{
        try(var client=ClickHouseCatalog.connect(login(e))){
            var result=new ArrayList<List<String>>();
            for(var data:client.query(sql+" SETTINGS max_execution_time=3,max_threads=2").path("data")){
                var row=new ArrayList<String>();
                for(var value:data)row.add(value.isNull()?null:value.asText());
                result.add(row);
            }
            return result;
        }
    }
}
