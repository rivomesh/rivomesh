# JDBC native row codecs

This connector library implements the optional `FidelityProvider` facet. The service entries live in the product modules. To find row codecs, load `FidelityProvider` with the connector class loader and select `NativeRows` instances by canonical product. The `CODECS` descriptor is a vocabulary, never evidence of a table match.

1. Inspect both endpoints with the actual dialect, topology, version, relation identity and schema revision. Use the product catalog reader where available. Supply native modifiers, ordered label or domain evidence and key semantics. JDBC metadata alone cannot prove table constraints. Require separate structural approval before creating or using a business table.
2. Pass the selected capture route and mode to `plan`. Incremental plans require the complete decoded column list in source order. Resolve capture privileges, slot identity, publication coverage and snapshot handoff with the existing source provider. Compare the current observations with `check` again on resume.
3. Read snapshot and target rows using `selectList()` and `read`. Use a trusted, quoted relation name and a stable key. On PostgreSQL, native text casts keep array bounds even when the driver switches to binary transfer. JSON bytes, binary data and text have distinct codecs.
4. On a dedicated writer or under a row lock, start a transaction. Bind the key probe and DML parameters, using `bind` for writable columns. Pass complete before and after images including computed values to `apply`. It skips an already applied image, rejects a stale prior row and rolls back a lossy conversion. The caller must roll back on failure and commit a receipt with the mutation before acknowledging progress. The compare-and-replay primitive assumes an ordered feed and one stable unique key. It does not handle primary key moves or decide transaction ordering.

[Executable examples](../../../tests/fidelity/sql/Pairs.java) cover the provider API. Existing tasks retain their configured type profiles. This library does not activate a new replication route by itself.

### Driver metadata

For a GaussDB PG-mode source and a PostgreSQL target, the product mapping permits
`nvarchar2` to `varchar` and `clob` to `text`. A driver label may differ only when
each side matches its own declared type. Both original labels remain in the pinned
plan. Strict mode still requires the same product and definition.

DM8 can report `VARCHAR` for a column declared as `VARCHAR2`. The DM reader
accepts both names and keeps them distinct when comparing endpoints. The GBase 8s
reader retains the complete DATETIME and INTERVAL qualifiers in `driverType`.
For SERIAL keys, bind the key in the predicate and update only mutable fields.

For HANA full-table reads in the current schema, pass the catalog table name
(with its original case) as the stable resource ID to `HanaRows.inspectTable`.
This requires visibility of `SYS.TABLE_COLUMNS`. The metadata-only reader cannot
distinguish a SECONDDATE from a TIMESTAMP or a SMALLDECIMAL from a DECIMAL.
