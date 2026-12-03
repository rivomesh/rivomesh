# ClickHouse Atomic profile

Build this standalone module with Java 21 and Maven after installing the matching
`rivomesh-connector-api` and `rivomesh-analytical-transport` artifacts. The module
uses both as provided dependencies. Add its JAR to the controller, CLI and
executor classpath alongside the application JAR. The service file registers
`RIVOMESH_CH_ATOMIC`; the original profile icon is shipped under this module's
private resource path.

The profile pins ClickHouse 25.8.33.6, a single Atomic server, MySQL as source,
and a local journal. It supports snapshot and snapshot followed by CDC. The
versioned destination uses the existing RowBinary and durable receipt protocol.
`indexPolicy` accepts `NONE` or `DATA_SKIPPING` and contributes to physical identity.
