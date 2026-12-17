package io.github.rivomesh;

import io.github.rivomesh.gaussdb.jdbc.Driver;

public final class GaussDbRestrictedQueryProvider extends GaussRestrictedQueryProvider {
    @Override public String product() { return "GAUSSDB"; }
    @Override protected Driver driver() { return new Driver(); }
}
