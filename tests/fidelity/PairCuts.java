package io.github.rivomesh;

/** Called only by the test copy of SnapshotDispatcher, before delivery and before ACK. */
public final class PairCuts {
    private static volatile String phase;
    private static volatile PipelineEngine active;
    public static void interrupt(String at)throws InterruptedException{
        if(!at.equals(phase))return;
        phase=null;
        active.requestStop();
        throw new InterruptedException(at);
    }
    static void exercise(PipelineConfig config,String... properties)throws Exception{
        if(!Boolean.getBoolean("fd.cuts"))return;
        String previous=System.getenv("FD_PREVIOUS_JAR");
        if(previous==null){
            stopAt(config,"journal");
            stopAt(config,"commit");
            return;
        }
        earlier(config,previous,"journal",properties);
        stopAt(config,"commit");
        earlier(config,previous,"commit",properties);
        System.out.println("COMPAT "+config.pipelineId+" old journal -> candidate commit -> old replay");
    }
    // The last classpath entry is the distribution. Retain only fixture classes and resources before it.
    private static void earlier(PipelineConfig config,String previous,String at,String[] properties)throws Exception{
        var cp=System.getProperty("java.class.path");
        int split=cp.lastIndexOf(java.io.File.pathSeparatorChar);
        var jar=java.nio.file.Path.of(previous).toRealPath();
        if(split<0||java.nio.file.Files.isSameFile(jar,java.nio.file.Path.of(cp.substring(split+1))))
            throw new IllegalArgumentException("Expected a separate previous JAR");
        var child=new ProcessBuilder(java.nio.file.Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Dfd.cuts=true","-cp",cp.substring(0,split+1)+jar,PairCuts.class.getName(),at,jar.toString())
                .redirectOutput(ProcessBuilder.Redirect.INHERIT).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try{
            try(var input=child.getOutputStream()){
                var overrides=new java.util.Properties();
                for(String name:properties)overrides.setProperty(name,System.getProperty(name));
                overrides.setProperty("config",io.github.rivomesh.cdc.Codec.encode(config));
                overrides.store(input,null);
            }
            if(!child.waitFor(45,java.util.concurrent.TimeUnit.SECONDS)||child.exitValue()!=0)
                throw new AssertionError("Previous worker failed at "+at);
        }finally{if(child.isAlive())child.destroyForcibly();}
    }
    public static void main(String[] args)throws Exception{
        var source=PipelineEngine.class.getProtectionDomain().getCodeSource().getLocation().toURI();
        if(!java.nio.file.Files.isSameFile(java.nio.file.Path.of(source),java.nio.file.Path.of(args[1])))
            throw new AssertionError("Worker loaded from wrong distribution");
        var overrides=new java.util.Properties();
        overrides.load(System.in);
        var json=(String)overrides.remove("config");
        overrides.forEach((k,v)->System.setProperty((String)k,(String)v));
        var config=io.github.rivomesh.cdc.Codec.decode(json,PipelineConfig.class);
        config.validate();
        stopAt(config,args[0]);
    }
    private static void stopAt(PipelineConfig config,String at)throws Exception{
        try(var engine=new PipelineEngine(config)){
            active=engine;phase=at;
            try {engine.run();}
            catch(Exception failure){if(phase!=null)throw failure;}
            if(phase!=null)throw new AssertionError("missed cut "+at);
            System.out.println("CUT "+config.pipelineId+" "+at);
        }finally{active=null;phase=null;}
    }
}
