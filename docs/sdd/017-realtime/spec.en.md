# RM-SDD-017 · spec

## RT-01 Session and reconnect

Same-origin cookie. Revalidate revocation and permissions without extending idle time. Resync on reconnect, fall back on failure.

## RT-02 Tasks

No idle session or task loop. Coalesce updates for visible tasks.

## RT-03 Approval inbox

Only own outcomes and authorized pending reviews. Recover offline, read by version, open details. Never push SQL.

## RT-04 Cluster and alerts

Verify cross-node delivery, deduplication, failover and worker and node alerts.

## RT-05 Bidirectional transport

Verify same-port WebSocket upgrade, dynamic subscriptions and proxy compatibility.
