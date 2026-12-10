import com.sun.management.ThreadMXBean;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TransactionProjection;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Isolates transaction projection from database I/O and journal processing. */
class TransactionProjectionBenchmark {
    private static volatile SourceTransaction output;

    public static void main(String[] args) {
        var source = new SourceTransaction();
        source.id = "bench";
        source.streamGeneration = "projection";
        source.position = new SourcePosition(1, "TEST", "source", Map.of("sequence", "1"));
        var table = new TableSchema();
        table.id = "table";
        var excluded = new TableSchema();
        excluded.id = "excluded";
        for (int i = 0; i < 500; i++) {
            var change = new Change();
            change.eventId = "event-" + i;
            change.operation = Change.Operation.UPDATE;
            change.tableId = i % 2 == 0 ? table.id : excluded.id;
            change.before = List.of(Cell.value(Integer.toString(i)), Cell.value(("源端-" + i).repeat(40)));
            change.after = List.of(Cell.value(Integer.toString(i)), Cell.value(("updated-" + i).repeat(30)));
            source.changes.add(change);
        }
        var schemas = Map.of(table.id, table, excluded.id, excluded);
        var threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long threadId = Thread.currentThread().threadId();
        for (int trial = -2; trial < 5; trial++) {
            long before = threads.getThreadAllocatedBytes(threadId);
            long start = System.nanoTime();
            for (int i = 0; i < 400; i++) {
                output = TransactionProjection.project(source, change -> schemas.get(change.tableId),
                        model -> model == table);
            }
            long duration = System.nanoTime() - start;
            long bytes = threads.getThreadAllocatedBytes(threadId) - before;
            if (trial >= 0) System.out.printf(Locale.ROOT, "%.3f ms %d bytes%n", duration / 400_000_000.0, bytes / 400);
        }
        System.out.println(Codec.sha256(Codec.encode(output)));
    }
}
