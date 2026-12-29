package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.nio.file.*;
import java.io.*;
import java.util.*;

/** Bounded byte contract. No inference or re-encoding of nested physical types. */
final class ParquetOriginal {
    static final String DIGEST="parquet.original.sha256";
    private static final int CHUNK=64*1024;
    private ParquetOriginal() {}

    static SourceAdapter.Snapshot open(Path file, String expected, SourcePosition position) throws Exception {
        try (var db=ParquetFiles.engine(); var statement=db.createStatement();
             var rows=statement.executeQuery("SELECT * FROM read_parquet("+ParquetFiles.literal(file)+")")) {
            while(rows.next()) { /* force the decoder to traverse each row group */ }
        }
        var input=Files.newInputStream(file,LinkOption.NOFOLLOW_LINKS);
        return new SourceAdapter.Snapshot() {
            int index;
            public SourcePosition baseline(){return position;}
            public List<List<Cell>> next(int maximum) throws Exception {
                List<List<Cell>> rows=new ArrayList<>();
                while(rows.size()<Math.min(maximum,8)) {
                    byte[] chunk=input.readNBytes(CHUNK);
                    if (chunk.length==0) {
                        if (!expected.equals(ParquetFiles.digest(file))) throw changed();
                        break;
                    }
                    rows.add(List.of(Cell.value(Integer.toString(index++)),Cell.value(Base64.getEncoder().encodeToString(chunk))));
                }
                return rows;
            }
            public void close() throws IOException { input.close(); }
        };
    }

    interface Parts { String read(int n) throws Exception; }
    static void assemble(Parts parts,Journal.SnapshotState state,Path file,String expected) throws Exception {
        int sequence=0;
        long bytes=0;
        try(var output=Files.newOutputStream(file)) {
            for(int i=0;i<state.nextPart;i++){
                String part=parts.read(i);
                if(part==null)throw changed();
                for(var row:Codec.JSON.readTree(part)){
                    if(row.size()!=2 || !Integer.toString(sequence++).equals(row.path(0).path("value").textValue())) throw changed();
                    byte[] data=Base64.getDecoder().decode(row.path(1).path("value").asText());
                    bytes+=data.length;
                    if(data.length==0 || data.length>CHUNK || bytes>ParquetFiles.MAX_FILE_BYTES) throw changed();
                    output.write(data);
                }
            }
        }
        if(sequence!=state.rows || !expected.equals(ParquetFiles.digest(file))) throw changed();
    }
    static IllegalStateException changed(){return new IllegalStateException("PARQUET_SOURCE_FILE_CHANGED");}
}
