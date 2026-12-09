package io.github.rivomesh;

import io.github.rivomesh.api.ArchivedSourceRecovery;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;

/** Opens the admitted source and validates the original cut before performing an archive review. */
public final class SourceArchiveReview {
    private SourceArchiveReview() {}

    public static ArchivedSourceRecovery.ColumnChange column(PipelineConfig config, String generation,
            SourcePosition checkpoint, List<SourcePosition> dependencies, List<TableSchema> history, Object event)
            throws Exception {
        try (var source = PipelineSources.open(config, generation)) {
            if (!(source instanceof ArchivedSourceRecovery archive))
                throw new IllegalStateException("SOURCE_ARCHIVE_REVIEW_UNSUPPORTED");
            source.validateFailover(checkpoint, dependencies);
            return archive.reviewArchivedColumn(checkpoint, history, Codec.JSON.valueToTree(event));
        }
    }
}
