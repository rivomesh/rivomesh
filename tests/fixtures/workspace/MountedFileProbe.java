package io.github.rivomesh.platform;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.Map;
import java.util.List;

public final class MountedFileProbe {
    public static void main(String[] args) throws Exception {
        for (String product : new String[]{"CSV","PARQUET"}) {
            String format = product.toLowerCase(java.util.Locale.ROOT);
            Path root = Files.createDirectory(Path.of(System.getenv("RIVOMESH_"+product+"_ROOT"),"dataset"));
            Path path = root.resolve("orders."+format);
            if (product.equals("CSV")) {
                Files.writeString(path,"id,note\n1,中文\n2,ok\n");
            } else try (var db = DriverManager.getConnection("jdbc:duckdb:");
                        var sql = db.createStatement()) {
                sql.execute("COPY (SELECT i AS id, {'name': '中文','items':[1,2]} AS nested FROM range(5000) t(i)) TO '"
                        +path.toString().replace("'","''")+"' (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
            }
            var def = new ConnectionRegistry.Definition("test","1","test",product,format+"://local/dataset",
                    null,null,null,null,null,Map.of(),null,null);
            String query = "DESCRIBE \"orders\"";
            var first = MountedFileWorkspace.execute(def,query,1);
            var second = MountedFileWorkspace.execute(def,query+" OFFSET 1 VERSION "+first.rows().getFirst().get(5),1);
            var row = second.rows().getFirst();
            if (!first.truncated() || second.truncated() || !row.get(0).equals("2")
                    || !row.get(3).equals(Long.toString(Files.size(path)))
                    || !row.get(5).equals(java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)))))
                throw new AssertionError(row);
            if (product.equals("PARQUET") && (!row.get(2).contains("STRUCT") || Integer.parseInt(row.get(4))<2))
                throw new AssertionError(row);
            if (!MountedFileWorkspace.execute(def,"SELECT * FROM \"orders\"",1).truncated())
                throw new AssertionError("preview");
            for (String invalid : new String[]{query+"; SELECT 1","DESCRIBE \"../orders\"","DESCRIBE \"unknown\""}) {
                try {
                    MountedFileWorkspace.execute(def,invalid,1);
                    throw new AssertionError(invalid);
                } catch (RuntimeException expected) { }
            }
            Path prior = root.resolve("previous");
            Files.move(path,prior);
            try {
                MountedFileWorkspace.execute(def,query,1);
                throw new AssertionError("missing version");
            } catch (TaskService.Conflict expected) { }
            try {
                MountedFileWorkspace.execute(def,query+" VERSION "+row.get(5),1);
                throw new AssertionError("deleted source still visible");
            } catch (TaskService.Conflict expected) { }
            if (product.equals("CSV")) {
                Files.writeString(path,"id,note\n3,changed\n");
            } else try (var db=DriverManager.getConnection("jdbc:duckdb:"); var sql=db.createStatement()) {
                sql.execute("COPY (SELECT 42 AS id) TO '"+path.toString().replace("'","''")+"' (FORMAT PARQUET)");
            }
            try {
                MountedFileWorkspace.execute(def,query+" VERSION "+row.get(5),1);
                throw new AssertionError("stale version");
            } catch (TaskService.Conflict expected) {
                if (!"SNAPSHOT_FILE_VERSION_CHANGED".equals(expected.getMessage())) throw expected;
            }
            Files.delete(path);
            Files.move(prior,path);
            MountedFileWorkspace.execute(def,query+" VERSION "+row.get(5),1);
            for (var stem : List.of("orders__part_east","orders__part_west","other__part_west"))
                Files.copy(path,root.resolve(stem+"."+format));
            String partitions = "SHOW PARTITIONS FROM \"orders__part_east\"";
            var parts = MountedFileWorkspace.execute(def,partitions,1);
            var rest = MountedFileWorkspace.execute(def,partitions+" OFFSET 1",1);
            if (!parts.truncated() || rest.truncated() || !rest.rows().equals(
                    java.util.List.of(java.util.List.of("orders","west","orders__part_west"))))
                throw new AssertionError("partition scope");
            Files.createSymbolicLink(root.resolve("alias."+format),path);
            try {
                MountedFileWorkspace.execute(def,"DESCRIBE \"alias\"",1);
                throw new AssertionError("symlink");
            } catch (RuntimeException expected) { }
            System.out.println(product+" PASS");
        }
    }
}
