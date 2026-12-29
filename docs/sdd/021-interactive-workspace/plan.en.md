# RM-SDD-021 · Delivery plan

[Visual workspaces and browser acceptance V1–V5](visual-workspace.md)

## v0.3 · Extended acceptance

Follow A through G. Begin at WS-29c alongside WS-31a and WS-34a. Require A before enablement. After shared B and C checks, start D with MariaDB and ClickHouse. E reads may start earlier, mutations require C. Repeat relevant F checks per batch. WS-11 gates distributed write acceptance and WS-50 only. G independently validates five future families. Earlier M0 sequencing below is historical.

WS-01 through WS-27 retain their scope. Allocate 46 registered products across five existing SQL engines, 39 specialist products and two file providers. Prioritize 19 relational and seven analytical engines. AGE needs both SQL and graph checks. Each product has one owner and shares applicable common checks. Track entry points, declared capabilities and verified outcomes separately.

[Overall review and delivery stages (Chinese)](delivery-review.md) · [46-product baseline (Chinese)](product-baseline.md)

[Detailed design and code references](plan.md) · [Acceptance](acceptance.en.md)

The existing grid contains display strings and truncation metadata. The legacy structured change path has one key, one operation, a 16-row ceiling and a delete restriction. Delegated routes and direct execution also enforce their own input formats. PostgreSQL and openGauss register dedicated workspace writers. Each additional product needs its own proof.

1. M0. Capture current behavior and performance. Extract tab state, scoped capabilities and optional result-origin and change-plan contracts. Keep driver and dialect code in product modules. Start early GaussDB feasibility checks.
2. M1. Prove one end-to-end PostgreSQL workflow, including single-table edits, query completion, guarded preview, approval, transaction, receipt and failure recovery. Bind short-lived opaque row handles to the actor and result. Preserve an immutable, protected plan independently once accepted.
3. M2. Prioritize distributed GaussDB business acceptance. Verify openGauss and MySQL independently. Test composite keys and database scope. Authorize cross-database writes separately.
4. M3. Build bounded Redis, MongoDB, Kafka, Pulsar and OpenSearch readers. Load tools only inside the relevant workspace and retain existing previews.
5. M4. Introduce product-specific conditional writes, delivery and partial outcomes separately. Treat offset resets as operational actions with independent review. Qualify Elasticsearch separately.

Run single-node and three-node tests at every release. Route each plan to its owner, prevent duplicate execution after leader changes, and block unsupported writes during rolling upgrades. Keep old receipts readable during rollback. Compare cold loading, completion and editing against recorded baselines.

## 6. Connector expansion

M0 order is WS-01, 02, 20, 24, 21, 22, 23, 25 and 26. Freeze the shared implementation after migration. Repeat the check for each additional product and at WS-19. WS-27 exercises the guide independently after WS-26.

- Reuse existing loaders. Distinguish compatibility resources from installed providers and effective actions. Identify product, capability, contract version and origin. Report conflicting build declarations. Disable conflicted, incompatible or unavailable runtime capabilities without choosing by load order.
- Enforce the intersection of grants, credentials, object rules and actual executor capabilities per action. Recheck execution separately. Do not authorize against a union of nodes. A key-value plus stream fixture may expose browsing without publishing.
- Use trusted view keys with mount, update, disposal, cancellation and lazy loading. Never import code or render markup from product descriptors. Defer unsupported views with a clear reason.
- Product forms declare field types, purpose, required and exclusive rules, localized help and secret handling. Server validation remains authoritative. Preserve hidden legacy values. Distinguish keep, replace and clear. Bind certificates to managed versions.
- Dialects own identifier quoting, namespaces and authorized paged candidates. Do not infer another dialect or expose hidden metadata.
- Same-family patches may include product modules, private resources and drivers, tests, docs and module-list registration. Protect core sources, shared SPI, shared UI, authorization and build logic. Review genuinely new contracts separately.
- Check both source boundaries and an independently built provider on a frozen runtime. Product-generated resources may change, shared code must remain fixed. Test a new product ID as well as replacing an existing implementation. Verify that removal disables actions even if compatibility resources remain.
