package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Db2LogReader.Frame;
import io.github.rivomesh.cdc.Db2LogReader.Lri;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** One bounded, filtered SDK export for one table. Supply bounds and count independently
 * from the SDK, never from a persisted task cursor. A receiver owns durable acknowledgement. */
public final class Db2LogRange {
    private final String database, chain;
    private final TableSchema table;
    private final Lri oldest, head;
    private final List<Frame> frames;

    public Db2LogRange(String database, String logChain, int space, int object, TableSchema schema,
                       Lri oldest, Lri head, int count, List<String> records) throws Exception {
        if (database.isBlank() || logChain.isBlank() || count != records.size()
                || count > 10000 || oldest.compareTo(head) > 0)
            throw new IllegalArgumentException("DB2_RANGE");
        this.database = database;
        this.chain = Codec.sha256(Codec.encode(List.of(logChain, space, object)));
        this.table = Codec.decode(Codec.encode(schema), TableSchema.class);
        this.table.validate();
        this.oldest = oldest;
        this.head = head;
        var decoder = new Db2DmsDecoder(space, object, table);
        var decoded = new ArrayList<Frame>(count);
        long bytes = 0;
        for (int i=0; i<count; i++) {
            var line = records.get(i);
            bytes += line.length();
            if (line.length() > 262144 || bytes > 32L*1024*1024)
                throw new IllegalArgumentException("DB2_RANGE_SIZE");
            String[] parts = line.split(" ", 6);
            if (parts.length != 5) throw new IllegalArgumentException("DB2_RANGE");
            var next = i+1 == count ? head : Lri.parse(records.get(i+1).split(" ",2)[0]);
            LogDelivery.Row row = null;
            if (!parts[4].equals("-")) {
                byte[] payload = HexFormat.of().parseHex(parts[4]);
                row = decoder.decode(payload);
                if (!parts[3].equals(Integer.toString(Byte.toUnsignedInt(payload[1]))))
                    throw new IllegalArgumentException("DB2_OPCODE");
            }
            decoded.add(new Frame(line.substring(0,line.lastIndexOf(' ')),next,row));
        }
        frames = List.copyOf(decoded);
        // Reject even a malformed final frame before publishing the first transaction.
        read(null, ignored -> {});
    }

    public void read(SourcePosition saved, SourceAdapter.Receiver receiver) throws Exception {
        Db2LogReader.read(database,chain,table,saved,oldest,head,suffix(saved),receiver);
    }

    private List<Frame> suffix(SourcePosition saved) {
        var restart = saved == null ? oldest : Lri.parse(saved.getPayload().getOrDefault("restart",""));
        int index = 0;
        while (index < frames.size() && !frames.get(index).header().startsWith(restart+" ")) index++;
        if (index == frames.size() && !restart.equals(head)) throw new IllegalArgumentException("DB2_MISSING_RESTART");
        return frames.subList(index,frames.size());
    }

    /** Use the same generation for journal initialization and emitted transactions. */
    public String streamGeneration() { return chain; }

    public SourcePosition baseline() {
        return new LogDelivery("IBM_DB2",database,chain,chain,table,ignored -> {})
                .position(oldest.toString(),oldest.toString());
    }

    @FunctionalInterface
    public interface Pages {
        /** Return a validated page starting at requested, including an empty page when idle. */
        Db2LogRange fetch(Lri requested) throws Exception;
    }

    /** First check delivers this page. The frontier is the independently queried
     * exclusive log end at open, not the end of the first buffer during replay. */
    public SourceAdapter.Stream stream(SourcePosition saved, Lri frontier, Pages pages,
                                       SourceAdapter.Receiver receiver) {
        if (head.compareTo(frontier)>0 || (frames.isEmpty() && head.compareTo(frontier)<0) || (saved!=null &&
                Lri.parse(saved.getPayload().getOrDefault("commit","")).compareTo(frontier)>=0
                && !baseline().equals(saved))) throw new IllegalArgumentException("DB2_FRONTIER");
        var session=new Db2LogReader.Session(database,chain,table,saved,oldest,frontier,receiver);
        var initial=suffix(saved);
        var origin=baseline().getSourceId();
        return new SourceAdapter.Stream() {
            private Lri requested;
            private volatile boolean stopped, closed;
            // The pipeline and each sink can poll this same cursor concurrently.
            public synchronized void check() throws Exception {
                if (closed || stopped) throw new IllegalStateException("DB2_REOPEN_REQUIRED");
                stopped=true;
                var page=requested==null ? Db2LogRange.this : pages.fetch(requested);
                if (requested!=null && (!requested.equals(page.oldest) || !origin.equals(page.baseline().getSourceId())
                        || (page.frames.isEmpty() && requested.compareTo(frontier)<0)))
                    throw new IllegalStateException("DB2_PAGE_BOUNDARY");
                session.accept(page.head,requested==null ? initial : page.frames);
                requested=page.head;
                stopped=closed;
            }
            public void close() { closed=stopped=true; }
        };
    }
}
