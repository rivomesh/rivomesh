package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;
import java.io.OutputStream;
import java.sql.SQLException;
import java.util.Map;

/** Read and verify a complete native transaction following a durable checkpoint. */
public interface RetainedTransactionSource extends SourceAdapter {
    Map<String, Object> inspectDecodeBoundary(SourcePosition checkpoint) throws SQLException;

    Map<String, Object> verifyTransactionContents(SourcePosition checkpoint, Map<String, Object> boundary,
                                                  OutputStream retained) throws Exception;

    SourcePosition positionAfterExclusion(SourcePosition checkpoint, Map<?, ?> verifiedBoundary, String transactionId);
}
