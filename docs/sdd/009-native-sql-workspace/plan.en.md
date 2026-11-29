# Native SQL workspace

Reuse saved connections and live catalogs through a local native SQL API and a full page. The console account controls connection access and the database account controls SQL privileges.

ClickHouse uses its HTTP interface to select the database and result format. Hive uses the isolated HiveServer2 JDBC driver and the default database from the connection URL. Both share the existing result display, credentials and access controls. Native tests exercise queries, writes and permission failures.
