# RM-SDD-007 v0.1 · Data workspace and message sources

Keep task YAML at V1, pin connection revisions and honor executor access. Track qualification by product, version, role and deployment profile.

| ID | Priority and status | Title | Acceptance |
|---|---|---|---|
| DW-01 | P0 / DONE | Connection catalog API | Publish a versioned connection and object catalog API. In standalone and Ratis, pin the saved connection revision, role and executor. Verify authorization, pagination and routed responses. |
| DW-02 | P0 / DONE | Native object details and PostgreSQL projection | Verify native MySQL and PostgreSQL details for types, comments, defaults, keys, indexes, constraints and view definitions. Preserve native identity and conversion findings in the PostgreSQL projection. Track and qualify other database products separately. |
| DW-03 | P0 / DONE | Connector parameters and credential ownership | Use saved connection references for the wizard, API and YAML. Verify existing-task rebinding, rotation and retained receipts. Record and qualify TLS, Oracle SID and service name, wallets, Pulsar listenerName and other settings per role. |
| DW-04 | P0 / DONE | Connection and creation form improvements | Use the same catalog to browse objects and build tasks. Provide searchable product choices with icons and clear field, permission and preflight states. Verify keyboard, narrow layout, themes and both languages. |
| DW-05 | P1 / DONE | SQL workspace and governed writes | First verify PostgreSQL and MySQL read-only execution, cancellation, result bounds, export and audit. Extend documented dialects and verify approval and transaction boundaries separately for DML and DDL. |
| DW-06 | P1 / DONE | Existing business table policy | Choose data mode and business DDL policy independently per target. Verify unchanged existing DDL, rejection of missing or incompatible tables, receipt management and original-position recovery. |
| DW-07 | P0 / DONE | Kafka ingestion, forwarding and database storage | Verify durable per-partition positions, deferred acknowledgement, redelivery and takeover with native Kafka. Preserve keys and payload in Kafka-to-Kafka forwarding. Verify raw append, deduplication and original-position recovery in Kafka-to-PostgreSQL. |
| DW-08 | P1 / DONE | Additional broker consumption profiles | Qualify durable subscriptions, starting positions, acknowledgement, concurrency and replay for Pulsar, RabbitMQ queues and streams, RocketMQ, Redis Streams, JetStream, ActiveMQ Classic and Artemis. |
| DW-09 | P1 / DONE | Metadata collection and asset catalog | Provide scheduled and manual collection, access control, snapshot diffs, search and lineage. Verify pagination, endpoint loss and executor recovery. |
| DW-10 | P2 / DONE | Data asset exchange | Verify asset publication, subscription requests, approval, delivery tasks, receipts and grant revocation. |
| DW-11 | P2 / DONE | AI form drafts and diagnostic assistance | Generate reviewable drafts and diagnoses from authorized metadata. Reuse preflight and permissions. Verify sensitive-data exclusion, model failure and user confirmation. |
The collection and exchange acceptance records describe the earlier release candidate. See [RM-SDD-008](../008-connection-first-console/spec.en.md) for retirement and live catalog scope.
