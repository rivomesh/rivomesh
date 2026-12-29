package io.github.rivomesh.cdc;

/** A producer epoch identifies the feed, while the host owns the journal generation. */
public interface JournalBoundSource extends SourceAdapter {
    void bindGeneration(String generation);
}
