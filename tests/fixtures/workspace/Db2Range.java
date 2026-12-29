import io.github.rivomesh.cdc.*;
import io.github.rivomesh.cdc.Db2LogReader.*;
import java.nio.file.*;
import java.util.*;

/** The two input files are independent captures of the same bounded SDK range. */
class Db2Range {
    static TableSchema schema() {
        var table = new TableSchema();
        table.id = "events";
        table.name = "EVENTS";
        table.database = "FIXTURE";
        table.primaryKey.add("ID");
        for (String name : List.of("ID", "NOTE")) {
            var column = TableSchema.Column.messageField(name, TableSchema.Type.INT64, false);
            column.sourceType = "INTEGER";
            table.columns.add(column);
        }
        return table;
    }

    static NativeDelivery.Feed open(Path file, int space, int object) throws Exception {
        var table = schema();
        var lines = Files.readAllLines(file);
        if ((lines.size() != 9 && lines.size() != 10) || !lines.removeFirst().equals("RANGE"))
            throw new IllegalArgumentException("DB2_FIXTURE_RANGE");
        var head = Lri.parse(lines.removeLast());
        var oldest = Lri.parse(lines.getFirst().split(" ")[0]);
        var range = new Db2LogRange("fixture","isolated",space,object,table,oldest,head,lines.size(),lines);
        return range::read;
    }
    static void recovery(Path file, int space, int object) throws Exception {
        String payload = Files.readAllLines(file).get(1).split(" ", 2)[1];
        var lines = List.of("8/3 " + payload, "8/7 000000000002 " + payload.split(" ", 2)[1],
                "8/8 000000000002 0084 0 -", "8/10 " + payload.substring(0,12) + " 0084 0 -");
        var start = Lri.parse("8/3");
        var end = Lri.parse("8/11");
        var source = new Db2LogRange("fixture","first",space,object,schema(),start,end,4,lines);
        var txs = new ArrayList<SourceTransaction>();
        source.read(null,txs::add);
        if (txs.size()!=2 || !"8/3".equals(txs.getFirst().position.getPayload().get("restart")))
            throw new AssertionError("uncommitted unit lost");
        var replay = new Db2LogRange("fixture","first",space,object,schema(),start,end,4,lines);
        var recovered = new ArrayList<SourceTransaction>();
        replay.read(txs.getFirst().position,recovered::add);
        if (recovered.size()!=1 || !Codec.encode(txs.getLast()).equals(Codec.encode(recovered.getFirst())))
            throw new AssertionError("interleaved duplicate or missing transaction");
        replay.read(txs.getLast().position, tx -> { throw new AssertionError("duplicate tail"); });
        var replaced = new Db2LogRange("fixture","replacement",space,object,schema(),start,end,4,lines);
        NativeDelivery.reject(() -> replaced.read(txs.getFirst().position,recovered::add));
        NativeDelivery.reject(() -> new Db2LogRange("fixture","first",space,object,schema(),start,end,5,lines));
        // Compensation must follow a row and end in full rollback. Never
        // publish a commit following an unsupported savepoint rollback.
        var undo = "8/7 " + payload.substring(0,12) + " 0043 0 -";
        var commit = lines.getLast();
        for (var invalid : List.of(List.of(undo,commit), List.of(lines.getFirst(),undo,commit))) {
            NativeDelivery.reject(() -> new Db2LogRange("fixture","first",space,object,schema(),
                    Lri.parse(invalid.getFirst().split(" ")[0]),end,invalid.size(),invalid)
                    .read(null, tx -> { throw new AssertionError("published partial rollback"); }));
        }
        var damaged = new ArrayList<>(lines);
        damaged.set(3, damaged.get(3).replace("8/10","8/8"));
        NativeDelivery.reject(() -> new Db2LogRange("fixture","first",space,object,schema(),start,end,4,damaged));
        System.out.println("PASS simulated Db2 interleaving, resume, chain replacement, missing and repeated frames");
    }

    public static void main(String[] args) throws Exception {
        int space = Integer.parseInt(args[0]), object = Integer.parseInt(args[1]);
        var first = open(Path.of(args[2]),space,object);
        var second = open(Path.of(args[3]),space,object);
        var a = new ArrayList<SourceTransaction>();
        var b = new ArrayList<SourceTransaction>();
        first.read(null,a::add);
        second.read(null,b::add);
        if (!Codec.encode(a).equals(Codec.encode(b)) || a.size()!=2 || a.get(1).changes.size()!=2
                || !a.get(1).changes.getFirst().after.get(1).value.equals("-20"))
            throw new AssertionError("Db2 committed images");
        NativeDelivery.verify(first,second,"1:10","");
        if (args.length==5 && args[4].equals("simulate")) recovery(Path.of(args[2]),space,object);
        System.out.println("PASS Db2 DMS images, update rollback, delete and mirror resume");
    }
}
