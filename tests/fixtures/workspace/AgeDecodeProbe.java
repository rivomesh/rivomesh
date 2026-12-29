package io.github.rivomesh.age;
import java.nio.file.*;
import java.util.*;
public class AgeDecodeProbe {
    public static void main(String[] args)throws Exception {
        Path root=Path.of(args[0]);
        Map<Integer,String> labels=new HashMap<>();
        for(var line:Files.readAllLines(root.resolve("labels"))){
            var parts=line.split("=");
            labels.put(Integer.parseInt(parts[0]),parts[1]);
        }
        var frames=Files.readAllLines(root.resolve("frames")).stream().map(HexFormat.of()::parseHex).toList();
        var decoder=new AgePgOutput("demo","graph",labels,3);
        var commits=new ArrayList<AgePgOutput.Commit>();
        for(var frame:frames)decoder.accept(frame).ifPresent(commits::add);
        decoder.finish();
        if(!commits.stream().map(c->c.changes().size()).toList().equals(List.of(3,1,2))
                || !commits.get(1).changes().getFirst().after.getLast().value.contains("中文")
                || commits.getLast().changes().stream().anyMatch(c->c.before==null||c.after!=null))
            throw new AssertionError();
        for(int i=0;i<frames.size();i++){
            decoder=new AgePgOutput("demo","graph",labels,3);
            for(int j=0;j<i;j++)decoder.accept(frames.get(j));
            var frame=frames.get(i);
            try {
                decoder.accept(Arrays.copyOf(frame,frame.length-1));
                throw new AssertionError("accepted truncated frame "+i);
            } catch(java.nio.BufferUnderflowException|java.io.IOException expected){}
        }
        System.out.println("PASS AGE Java transactions and truncated frames");
    }
}
