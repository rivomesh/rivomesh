# Connections, tasks and read-only SQL workspace

| ID | Acceptance | Status |
|---|---|---|
| AC-CC-01 | The managed task wizard selects saved source, destination and external journal connections. Oracle binds CDB and PDB separately. Credentials are managed on connections, and existing tasks retain their resume identity. | DONE |
| AC-CC-02 | Standalone and Ratis expose no collection or exchange UI, APIs or scheduled services. Live catalogs and replication stay available, and upgrade leaves existing feature data directories intact. | DONE |
| AC-CC-03 | Administrators manage read-only identity and grants on the connection. The workspace resolves the connection revision, shows only authorized catalog objects and retains timeouts, cancellation, redaction, audit and revocation. | DONE |
| AC-CC-04 | The workspace combines an object tree, properties, generated queries, object completion, parameters and results. Query syntax and capabilities follow qualified database profiles. | DONE |
| AC-CC-05 | The searchable product picker shows official icons and product capabilities per option and supports keyboard, both languages, both themes and narrow screens. Creation and configuration forms share validation, dialog actions and focus behavior. | DONE |
| AC-CC-06 | Use new user, analyst, operator and auditor stories to cover connections, tasks, queries, upgrade and access. Test the workflows in Chrome and verify permissions and replication on native databases. | DONE |
| AC-CC-07 | Charts and metric details display readable capacity and duration units and preserve exact counts. | DONE |
| AC-CC-08 | The wizard uses a grouped icon picker with search, keyboard and narrow-screen support. The SQL workspace translates labels and aligns padded panels and controls. | DONE |

## Evidence

The checks used a single runtime candidate with SHA-256 `79f3bb8b3fe0687673668e585490a07d338ffd1f8f09e1201522c1f43bf0ab82`.

- CC-01 · Chrome covers inline connection creation, task drafts, PostgreSQL, Oracle CDB/PDB and RocketMQ references, initial task state and reference export. The Ratis native run covers rebinding and checkpoint recovery.
- CC-02 · Packaged Chrome, standalone PostgreSQL and Ratis expose no retired routes. The standalone fixture preserves the two prior data directories and continues to read the live catalog.
- CC-03 · MySQL 8.4, PostgreSQL 17 and SQL Server 2025 verify query identity, object scope, live columns and read admission. PostgreSQL verifies delegation, redaction and revocation.
- CC-04 · Browser component tests cover the authorized catalog, object properties, generated bounded SELECT statements, object insertion and credential-free query forms. The native suites exercise execution budgets and audit.
- CC-05 · Chrome verifies per-option icons, product filtering and Escape focus restoration. The browser fixtures verify 12 role, language and theme combinations across standalone and Ratis views.
- CC-06 · 304 console tests, 23 packaged Chrome checks, 21 PostgreSQL checks and 8 native Ratis checks passed. The MySQL and SQL Server fixtures each recorded five passing native checks.

The development container runs `6e080b72c0756b26f157b748858f2e3dc97ee060304b548cf1eba426aeb419f4`. Compared with the tested package, it updates only the embedded English and Chinese deployment guides. Health and checkpoint comparisons passed for both existing bound tasks.

## Metric units and console layout

- CC-07 · UI tests covered binary size and CPU duration scaling, one vertical-axis unit per chart, units on cumulative and hourly values, and exact large integer counts. All 305 UI tests passed.
- CC-08 · The development artifact passed 23 Chrome checks. WebKit 26.6 verified product groups, popup bounds and keyboard selection in Chinese dark mode, SQL toolbar height and alignment, language switching, and the 320-pixel layout.

The development container runs `2f05003493f49e2f1d47b7002528ba993362ebd10327feb9eeb2bfce502e902b`. Health checks passed and the two existing tasks retained their connection bindings and checkpoints.

CC-08 regression · WebKit 26.6 reproduced premature picker dismissal when a pointer press moved focus away from the search field. The fix passed pointer selection in the connection, source and destination pickers, plus touch selection in the source picker. Artifact `e998a3f8f941a8e8d5a344b6722356e02e2535cc2ba41f01032856ab60d45b31` passed 23 Chrome checks and the development container health, binding and checkpoint comparisons.
