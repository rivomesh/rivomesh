import io.github.rivomesh.fidelity.*;
import io.github.rivomesh.api.FidelityProvider.*;
import java.sql.*;
import java.util.*;

class Pairs {
    interface Action { void run() throws Exception; }
    static void reject(String reason,Action action)throws Exception{
        try{action.run();}
        catch(IllegalArgumentException e){if(e.getMessage().startsWith("NATIVE_ROW_"+reason))return;throw e;}
        throw new AssertionError("missing rejection "+reason);
    }
    static List<String> row(Connection c,JdbcImage codec,String table,int id)throws Exception{
        try(var q=c.createStatement();var r=q.executeQuery("SELECT "+codec.selectList()+" FROM "+table+" WHERE id="+id)){
            return r.next()?codec.read(r):null;
        }
    }
    static void apply(Connection c,JdbcImage codec,Description target,String table,List<String> before,List<String> after)throws Exception{
        var columns=target.root().children().stream().filter(f->!f.parameters().containsKey("generated")).map(Descriptor::name).toList();
        String names=String.join(",",columns);
        String params=String.join(",",Collections.nCopies(columns.size(),"?"));
        String set=String.join(",",columns.stream().map(n->n+"=?").toList());
        String sql=before==null?"INSERT INTO "+table+"("+names+") VALUES("+params+")"
                :after==null?"DELETE FROM "+table+" WHERE id=?":"UPDATE "+table+" SET "+set+" WHERE id=?";
        int id=Integer.parseInt((before==null?after:before).getFirst());
        try(var select=c.prepareStatement("SELECT "+codec.selectList()+" FROM "+table+" WHERE id=?");
            var dml=c.prepareStatement(sql)){
            select.setInt(1,id);
            int p=after==null?1:codec.bind(dml,after,1);
            if(before!=null)dml.setInt(p,id);
            for(int i=0;i<3;i++){
                assert codec.apply(select,dml,before,after)==(i==0);
                c.commit();
            }
        }
        assert Objects.equals(row(c,codec,table,id),after);
    }
}
