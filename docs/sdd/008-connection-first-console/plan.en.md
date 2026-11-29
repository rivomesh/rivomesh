# Connections, tasks and read-only SQL workspace

1. Update connection references and JSON/YAML entry points, and separate live catalog from retired features.
2. Configure query identity on the connection. Reuse authorization, dialects and resource limits.
3. Implement object browsing, SQL editing, product selection and shared form behavior.
4. Run browser, native engine and upgrade regressions on the packaged artifact.

## State and authorization

- The wizard and managed V1 endpoint submit connection references and synchronization settings. CLI files and existing tasks keep their established configuration entry points. Credential rotation uses the existing stop, review and rebind sequence to verify the identity and checkpoint.
- The connection and executor hold the encrypted read-only query profile. Grants constrain the object tree. Relation details are loaded on selection. Approved writes use the existing separate process.
- Upgrade preserves old collection and exchange directories. Live catalog reads, replication, native receipts and existing audit remain available.
- CC-07/08 · Scale quantities in the console while preserving sample values. Reuse product marks and wizard field state, and correct SQL workspace translation loading and panel layout.
