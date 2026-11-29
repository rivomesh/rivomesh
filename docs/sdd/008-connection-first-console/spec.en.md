# RM-SDD-008 · Connections, tasks and read-only SQL workspace

[RM-SDD-009](../009-native-sql-workspace/spec.en.md) defines the current console SQL entry point. This specification records the earlier bounded query profile.

This package covers managed connection references, least-privilege live catalogs and console usability.

- CC-01 · The managed task wizard selects saved source, destination and external journal connections. Oracle binds CDB and PDB separately. Credentials are managed on connections, and existing tasks retain their resume identity.
- CC-02 · Standalone and Ratis expose no collection or exchange UI, APIs or scheduled services. Live catalogs and replication stay available, and upgrade leaves existing feature data directories intact.
- CC-03 · Administrators manage read-only identity and grants on the connection. The workspace resolves the connection revision, shows only authorized catalog objects and retains timeouts, cancellation, redaction, audit and revocation.
- CC-04 · The workspace combines an object tree, properties, generated queries, object completion, parameters and results. Query syntax and capabilities follow qualified database profiles.
- CC-05 · The searchable product picker shows official icons and product capabilities per option and supports keyboard, both languages, both themes and narrow screens. Creation and configuration forms share validation, dialog actions and focus behavior.
- CC-06 · Use new user, analyst, operator and auditor stories to cover connections, tasks, queries, upgrade and access. Test the workflows in Chrome and verify permissions and replication on native databases.
- CC-07 · Charts and metric details display readable capacity and duration units and preserve exact counts.
- CC-08 · The wizard uses a grouped icon picker with search, keyboard and narrow-screen support. The SQL workspace translates labels and aligns padded panels and controls.
