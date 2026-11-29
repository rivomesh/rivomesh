# Implementation order

1. Correct task controls and explain unavailable actions. Verify standalone and Ratis state examples and packaged browser behavior.
2. Develop connection-first setup and define connector contracts in parallel. Describe capabilities per product, role, version, mode and topology. Use task state and permissions to explain current eligibility.
3. Extract a dual-role PostgreSQL connector. Verify its boundaries with MySQL, Kafka and H2, including connection loss, ambiguous commit and original-position recovery.
4. Link metrics and lifecycle records by process instance. Show capture, journal and target progress, including stale and missing observations.
5. Centralize artifact lookup, then move the former `sync-app/` module to `runtime/`. Check Java packages, the JAR, Docker, Linux and Kubernetes separately.
6. Walk through ordinary and advanced controls on standalone and Ratis in Chrome. Check visual components, text, accessibility and responsive layout against the website brand guidelines.

Verify the operator path from saved connections through task creation, preview, start, diagnostics and receipts. Verify the release path from packaging through resuming an existing bound task at its journal and destination positions.
