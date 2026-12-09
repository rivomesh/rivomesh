package io.github.rivomesh.api;

/** Invokes the host's journal-backed receipt review from a product-owned legacy command. */
public interface JdbcReceiptReviewCommand {
    int run(String product, String[] args);
}
