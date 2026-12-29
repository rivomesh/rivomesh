package io.github.rivomesh.example.csv;

import io.github.rivomesh.cdc.ParquetFiles;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;

/** Isolate crash injection in a child JVM. Only operate in the runner's temporary fixture. */
public final class InterruptedPublication {
    static void publish(boolean csv,Path destination,Path stage) throws Exception {
        if (csv) MountedCsv.link(destination,stage);
        else ParquetFiles.link(destination,stage);
    }
    static String version(boolean csv,Path file) throws Exception {
        return csv ? MountedCsv.digest(file) : ParquetFiles.digest(file);
    }
    public static void main(String[] args) throws Exception {
        for (String type : new String[]{"CSV","PARQUET"}) {
            if (args.length>0 && !type.equals(args[0])) continue;
            boolean csv=type.equals("CSV");
            Path root=Path.of(System.getenv("RIVOMESH_"+type+"_ROOT"),"dataset");
            Path source=root.resolve(csv?"orders.csv":"orders.parquet");
            Path stage=root.resolve(".sealed"), target=root.resolve(csv?"next.csv":"next.parquet");
            if(args.length>0) {
                if(!version(csv,stage).equals(args[1]))throw new AssertionError("version changed");
                publish(csv,target,stage);
                Runtime.getRuntime().halt(73); // published, receipt not recorded
            }
            String prior=version(csv,source);
            Files.copy(source,stage);
            if(csv) MountedCsv.force(stage); else ParquetFiles.force(stage);
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "-cp",System.getProperty("java.class.path"),InterruptedPublication.class.getName(),type,prior)
                    .inheritIO().start();
            if(!child.waitFor(15,TimeUnit.SECONDS)){child.destroyForcibly();throw new AssertionError("timeout");}
            if(child.exitValue()!=73 || !Files.isSameFile(stage,target) || !prior.equals(version(csv,target)))
                throw new AssertionError("lost publication");
            Path conflicting=Files.writeString(root.resolve(".different"),"different");
            try {
                publish(csv,target,conflicting);
                throw new AssertionError("overwrite");
            } catch (FileAlreadyExistsException expected) {
                if(!prior.equals(version(csv,target)) || !prior.equals(version(csv,source))
                        || !Files.isSameFile(stage,target))throw new AssertionError("prior version changed");
            }
            Files.delete(target);
            if(!prior.equals(version(csv,stage)))throw new AssertionError("lost staged version");
            publish(csv,target,stage);
            if(!Files.isSameFile(stage,target))throw new AssertionError("retry lost ownership");
            Files.delete(target);
            Files.copy(stage,target);
            if(!prior.equals(version(csv,target)) || Files.isSameFile(stage,target))
                throw new AssertionError("independent file mistaken for an owned publication");
            try {
                publish(csv,target,stage);
                throw new AssertionError("adopted a replacement with identical bytes");
            } catch (FileAlreadyExistsException expected) { }
            System.out.println(type+" atomic link, interruption and conflict PASS");
        }
    }
}
