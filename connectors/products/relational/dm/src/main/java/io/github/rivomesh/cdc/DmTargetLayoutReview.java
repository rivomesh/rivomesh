package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcReceiptReviewCommand;

import java.util.ServiceLoader;

/** Preserves the documented classpath command for standalone receipt review. */
public final class DmTargetLayoutReview {
    private DmTargetLayoutReview() {}

    public static void main(String[] args) {
        var command = ServiceLoader.load(JdbcReceiptReviewCommand.class).findFirst()
                .orElseThrow(() -> new IllegalStateException("JDBC_RECEIPT_REVIEW_HOST_UNAVAILABLE"));
        int status = command.run("DM", args);
        if (status != 0) System.exit(status);
    }
}
