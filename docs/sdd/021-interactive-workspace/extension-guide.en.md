# Read-only workspace extension example

[中文](extension-guide.md) · [Evidence](baseline.md)

Use Python 3.11+, a JDK supporting release 21 and the full application with H2. This sample tests registration and the read SPI with synthetic data. It has no live driver implementation or HTTP write endpoint.

## Reproduce in a clean directory

From the repository root, set BASE_REF to the independently reviewed core baseline listed in the evidence. Never substitute the extension candidate itself.

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am -DskipTests package
ARTIFACT="$PWD/runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar"
python3 tests/workspace-extension-boundary.py --base "${BASE_REF:?}" --artifact "$ARTIFACT"
python3 tests/workspace-extension-install.py --artifact "$ARTIFACT"
```

The installer assigns a random product ID, copies the [template](../../../tests/fixtures/workspace/ExampleProvider.java.in) into a temporary directory and builds two independent jars. Fresh JVMs load no provider, the table provider, the JSON replacement and finally no provider. The probe checks the catalog, credential-free form, bilingual labels, declared view, synthetic read, revocation, forbidden updates and audit summary construction. It does not verify HTTP audit persistence. Temporary files are removed on exit. Run again for a different ID.

## Boundaries

- Register JdbcWorkspaceProvider and WorkspaceExtension under META-INF/services. Package META-INF/rivomesh/connection-forms/PRODUCT.json beside the provider. The example uses NONE authentication and Chinese then English labels. Real implementations must validate endpoints, authentication and managed certificates.
- Version 1 BROWSE never grants writes, publishing or administration. The sample only accepts the example handle and one row. Real requests must recheck destination and resource access. Never forward arbitrary browser commands to a driver.
- Only trusted built-in view keys are supported. Keep product-name branches out of shared JavaScript, dependencies and core catalogs. To roll back, remove the sample jar and restart the isolated process. Never reuse production connections or slots.

| Failure | Check |
|---|---|
| catalog mismatch | Both service descriptors, versions and the runtime classpath |
| form missing | Exact case of the product ID and co-location of form and provider |
| availability mismatch | Duplicates, dependencies and supported versions. Keep authorization intact |
| Changed protected path | Review the core diff separately from the product extension |
