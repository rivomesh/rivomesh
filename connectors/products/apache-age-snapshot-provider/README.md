# Apache AGE snapshot provider

This JAR adds both Apache AGE roles for version 1.6.0 on PostgreSQL 16. The core
supplies the published connector API and PostgreSQL JDBC driver. The provider
is discovered with Java ServiceLoader. It uses the executor's JDBC connection
policy, its configured credential, and the host journal's snapshot receipts
and epoch fences.

The source reads each selected graph as `graph_entities`. Native entity IDs
and edge endpoints retain their original string form. A graph's database
identity and native graph OID bind its source position.

The destination stages the six graph entity columns with the original
snapshot-part receipts. It publishes all vertices before resolving the edge
endpoints against the actual destination IDs, within one PostgreSQL
transaction. The graph, ownership seal and native graph ID commit together.
Both roles support full snapshots. The target allows one mapped graph with
at most 5,000 entities. Source and destination version and mode checks
are unchanged.

The default distribution includes this provider. Build its standalone JAR
from the repository root with JDK 21.

```sh
mvn -pl connector-api -am -DskipTests install
mvn -f connectors/products/apache-age-snapshot-provider/pom.xml package
```

For a runtime packaged with `-Drivomesh.nativeSnapshot.external=true`, add the
provider JAR to the Controller, Agent and Worker classpaths where Apache AGE
tasks are configured or run. See the [native acceptance fixture](../../../tests/apache-age-snapshot-provider.py)
for compatible artifacts and the replay checks.
