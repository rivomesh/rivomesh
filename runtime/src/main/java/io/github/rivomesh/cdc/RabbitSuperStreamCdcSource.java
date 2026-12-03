package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Captures fixed Super Stream partitions and journals a single monotonic vector before acknowledging a message. */
public final class RabbitSuperStreamCdcSource implements SourceAdapter {
    private final RabbitStreamIngress.Settings settings;
    private final String sourceId;
    private final List<String> names;
    private final List<RabbitStreamCdcSource> partitions = new ArrayList<>();
    private SourcePosition baseline;

    public RabbitSuperStreamCdcSource(PipelineConfig config, String generation) throws Exception {
        settings = RabbitStreamCdcSource.connectionSettings(config.source);
        sourceId = config.source.clusterId;
        names = RabbitStreamIngress.partitionNames(settings.stream(), config.source.rabbitStream.superStreamPartitions);
        try {
            for (String name : names) partitions.add(new RabbitStreamCdcSource(config, generation, name));
        } catch (Exception failure) {
            try { close(); } catch (Exception closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    private void verifyTopology() throws Exception {
        try { RabbitStreamIngress.verifyPartitions(settings, names); }
        catch (RabbitStreamIngress.Failure failure) { throw RabbitStreamCdcSource.translated(failure); }
    }

    @Override public String type() { return "RABBITMQ_STREAM"; }
    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        verifyTopology();
        for (var partition : partitions) partition.discover();
        return List.of(RabbitStreamCdcSource.table());
    }

    @Override public SourcePosition position() throws Exception {
        var offsets = new LinkedHashMap<String, String>();
        offsets.put("superStream", settings.stream());
        for (int index = 0; index < names.size(); index++)
            offsets.put(names.get(index), Codec.encode(partitions.get(index).position()));
        return vector(offsets);
    }

    private SourcePosition vector(Map<String, String> offsets) {
        return new SourcePosition(1, type(), sourceId, offsets);
    }

    private Map<String, String> payload(SourcePosition position) {
        position.requireSupportedFormat();
        var offsets = position.getPayload();
        if (!type().equals(position.getSourceType()) || !sourceId.equals(position.getSourceId())
                || !settings.stream().equals(offsets.get("superStream")) || offsets.size() != names.size() + 1
                || names.stream().anyMatch(name -> offsets.get(name) == null))
            throw new IllegalArgumentException("RABBIT_SUPER_STREAM_SOURCE_POSITION_INVALID");
        return offsets;
    }

    private SourcePosition child(Map<String, String> offsets, String name) {
        return Codec.decode(offsets.get(name), SourcePosition.class);
    }

    private void verify(SourcePosition position, List<SourcePosition> dependencies, boolean retained) throws Exception {
        verifyTopology();
        var offsets = position == null ? null : payload(position);
        var dependencyOffsets = dependencies.stream().map(this::payload).toList();
        for (int index = 0; index < names.size(); index++) {
            String name = names.get(index);
            var capture = offsets == null ? null : child(offsets, name);
            var required = dependencyOffsets.stream().map(vector -> child(vector, name)).toList();
            var partition = partitions.get(index);
            if (retained) partition.validateFailover(capture, required);
            else partition.checkTopology(capture, required);
        }
    }

    @Override public void validateFailover(SourcePosition position, List<SourcePosition> dependencies) throws Exception {
        verify(position, dependencies, true);
    }

    @Override public void checkTopology(SourcePosition position, List<SourcePosition> dependencies) throws Exception {
        verify(position, dependencies, false);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        if (position == null) return false;
        var offsets = payload(position);
        for (int index = 0; index < names.size(); index++)
            if (partitions.get(index).includes(child(offsets, names.get(index)), transactionId)) return true;
        return false;
    }

    @Override public boolean covers(SourcePosition position, SourcePosition required) {
        if (position == null || required == null) return false;
        var actual = payload(position);
        var expected = payload(required);
        for (int index = 0; index < names.size(); index++) {
            String name = names.get(index);
            if (!partitions.get(index).covers(child(actual, name), child(expected, name))) return false;
        }
        return true;
    }

    @Override public Snapshot snapshot(TableSchema table) {
        if (baseline == null || !RabbitStreamCdcSource.table().id.equals(table.id))
            throw new IllegalStateException("RABBIT_SUPER_STREAM_SOURCE_BASELINE_REQUIRED");
        var initial = baseline;
        return new Snapshot() {
            @Override public SourcePosition baseline() { return initial; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws Exception {
        var offsets = payload(captured);
        var initial = new LinkedHashMap<>(offsets);
        for (int index = 0; index < names.size(); index++) {
            String name = names.get(index);
            initial.put(name, Codec.encode(partitions.get(index).initialPosition(child(offsets, name))));
        }
        baseline = vector(initial);
        var capture = new Capture(offsets, receiver);
        try {
            for (int index = 0; index < names.size(); index++) {
                String name = names.get(index);
                capture.streams.add(partitions.get(index).stream(child(offsets, name),
                        transaction -> capture.commit(name, transaction)));
            }
            return capture;
        } catch (Exception failure) {
            try { capture.close(); } catch (Exception closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public void close() throws Exception { closeAll(partitions); }

    static void closeAll(List<? extends AutoCloseable> resources) throws Exception {
        Exception failure = null;
        for (var resource : resources) {
            try { resource.close(); }
            catch (Exception closing) {
                if (failure == null) failure = closing;
                else failure.addSuppressed(closing);
            }
        }
        if (failure != null) throw failure;
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final List<Stream> streams = new ArrayList<>();
        private Map<String, String> offsets;
        private Exception failedCommit;

        Capture(Map<String, String> offsets, Receiver receiver) {
            this.offsets = offsets;
            this.receiver = receiver;
        }

        synchronized void commit(String name, SourceTransaction transaction) throws Exception {
            if (failedCommit != null) throw failedCommit;
            var next = new LinkedHashMap<>(offsets);
            next.put(name, Codec.encode(transaction.position));
            transaction.position = vector(next);
            try {
                receiver.committed(transaction);
                offsets = next;
            } catch (Exception failure) {
                // Another partition must never overwrite the last successfully journaled vector.
                failedCommit = failure;
                throw failure;
            }
        }

        @Override public void check() throws Exception {
            for (var stream : streams) stream.check();
        }

        @Override public void close() throws Exception {
            receiver.cancelled();
            closeAll(streams);
        }
    }
}
