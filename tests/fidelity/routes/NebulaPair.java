package io.github.rivomesh.nebula;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import java.util.*;
public class NebulaPair {
    private static void previous(String port,String phase)throws Exception{
        var old=java.nio.file.Path.of(System.getenv("FD_PREVIOUS_JAR")).toRealPath();
        var runtime=NativeGraph.class.getProtectionDomain().getCodeSource().getLocation().toURI();
        if(java.nio.file.Files.isSameFile(old,java.nio.file.Path.of(runtime)))throw new AssertionError("same build");
        var fixtures=NebulaPair.class.getProtectionDomain().getCodeSource().getLocation().toURI();
        var process=new ProcessBuilder("java","-ea","-cp",old+java.io.File.pathSeparator+java.nio.file.Path.of(fixtures),
            NebulaPair.class.getName(),port,phase).inheritIO().start();
        try{
            if(!process.waitFor(60,java.util.concurrent.TimeUnit.SECONDS)||process.exitValue()!=0)
                throw new AssertionError("old graph apply failed");
        }finally{if(process.isAlive())process.destroyForcibly();}
    }
    public static void main(String[] args)throws Exception{
        var l=new Login("nebula://127.0.0.1:"+args[0],"root","nebula",null);
        if(args.length==2){
            var graph=NativeGraph.read(l,"lab","person","knows");
            assert graph.vertices().size()==2&&graph.edges().size()==3;
            var empty=new NativeGraph.Image("person","knows",Map.of(),Map.of());
            NativeGraph.apply(l,"dst",empty,graph);
            assert graph.equals(NativeGraph.read(l,"dst","person","knows"));
            System.out.println("PASS previous graph "+args[1]);
            return;
        }
        try(var g=new GraphSession(l)){
            g.use("dst");g.run("DROP TAG rm_row");g.run("CREATE TAG person(name string, age int)");g.run("CREATE EDGE knows(label string)");
            g.use("lab");g.run("DROP TAG rm_feed_tag_person");
            g.run("INSERT EDGE knows(label) VALUES \"a\"->\"b\"@0:(\"parallel\"),\"a\"->\"a\"@-1:(\"loop\")");
            Thread.sleep(9000);
            var empty=NativeGraph.read(l,"dst","person","knows");
            var first=NativeGraph.read(l,"lab","person","knows");
            assert first.vertices().size()==2&&first.edges().size()==3;
            if(System.getenv("FD_PREVIOUS_JAR")!=null){
                previous(args[0],"initial");
                NativeGraph.apply(l,"dst",empty,first);
                previous(args[0],"rollback");
                System.out.println("COMPAT Nebula old -> candidate -> old, same graph and ranks");
            }else NativeGraph.apply(l,"dst",empty,first);
            NativeGraph.apply(l,"dst",empty,first);
            var changed=new HashMap<>(first.edges());
            changed.put(new NativeGraph.Edge("a","b",0),"{\"label\":\"conflict\"}");
            try {
                NativeGraph.apply(l,"dst",empty,new NativeGraph.Image("person","knows",first.vertices(),changed));
                throw new AssertionError("rank conflict");
            } catch(IllegalStateException expected){assert expected.getMessage().equals("NEBULA_NATIVE_GRAPH_MISMATCH");}
            try {
                new NativeGraph.Image("person","knows",Map.of(),first.edges());
                throw new AssertionError("orphan");
            } catch(IllegalStateException expected){assert expected.getMessage().equals("NEBULA_NATIVE_GRAPH_MISMATCH");}
            assert first.equals(NativeGraph.read(l,"dst","person","knows"));
            g.run("INSERT VERTEX person(name,age) VALUES \"b\":(\"new\",22)");
            var update=NativeGraph.read(l,"lab","person","knows");
            NativeGraph.apply(l,"dst",first,update);
            g.run("DELETE VERTEX \"b\" WITH EDGE");
            var last=NativeGraph.read(l,"lab","person","knows");
            NativeGraph.apply(l,"dst",update,last);
            NativeGraph.apply(l,"dst",update,last);
            assert last.vertices().size()==1&&last.edges().containsKey(new NativeGraph.Edge("a","a",-1));
            System.out.println("PASS Nebula native self-loop, parallel edges, dependent deletion");
        }
    }
}
