# RM-SDD-021 · Delivery plan

[Detailed design and code references](plan.md) · [Acceptance](acceptance.en.md)

The existing grid contains display strings and truncation metadata. The legacy structured change path has one key, one operation, a 16-row ceiling and a delete restriction. Delegated routes and direct execution also enforce their own input formats. PostgreSQL and openGauss register dedicated workspace writers. Each additional product needs its own proof.

1. M0. Capture current behavior and performance. Extract tab state, scoped capabilities and optional result-origin and change-plan contracts. Keep driver and dialect code in product modules. Start early GaussDB feasibility checks.
2. M1. Prove one end-to-end PostgreSQL workflow, including single-table edits, query completion, guarded preview, approval, transaction, receipt and failure recovery. Bind short-lived opaque row handles to the actor and result. Preserve an immutable, protected plan independently once accepted.
3. M2. Prioritize distributed GaussDB business acceptance. Verify openGauss and MySQL independently. Test composite keys and database scope. Authorize cross-database writes separately.
4. M3. Build bounded Redis, MongoDB, Kafka, Pulsar and OpenSearch readers. Load tools only inside the relevant workspace and retain existing previews.
5. M4. Introduce product-specific conditional writes, delivery and partial outcomes separately. Treat offset resets as operational actions with independent review. Qualify Elasticsearch separately.

Run single-node and three-node tests at every release. Route each plan to its owner, prevent duplicate execution after leader changes, and block unsupported writes during rolling upgrades. Keep old receipts readable during rollback. Compare cold loading, completion and editing against recorded baselines.
