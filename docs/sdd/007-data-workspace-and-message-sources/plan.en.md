# Implementation order

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

1. Reuse the connection registry, read-only catalog access and signed Ratis routing for versioned connection details, catalog pages and object details. Enrich native properties per product and report PostgreSQL projection differences.
2. Add role-specific connection settings, credential references and existing-task rebinding. Use the same catalog and validation in the connection workspace, wizard and API. Qualify MySQL and PostgreSQL first, followed by Oracle, SQL Server and other supported products.
3. Treat business DDL and data synchronization as separate settings. Extend SQL dialects, read and write boundaries, audit and transaction handling independently.
4. Specify message events, native positions and acknowledgement. Qualify Kafka forwarding and PostgreSQL delivery first, then verify the subscription, retention and recovery rules of each additional broker profile.
5. Use the catalog contract for scheduled collection and asset search, then add publication, subscriptions, approvals and delivery. Reuse access and preflight for reviewable AI form drafts and diagnosis.
6. Record exact versions, permissions, executor scope and recovery evidence per acceptance. Update the bilingual compatibility matrix and acceptance record.
