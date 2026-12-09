package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcReceiptReviewCommand;

public final class ReceiptLayoutReviewCommand implements JdbcReceiptReviewCommand {
    @Override public int run(String product, String[] args) {
        return new ReceiptLayoutReview(product).run(args);
    }
}
