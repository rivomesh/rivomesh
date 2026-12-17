package io.github.rivomesh;

import io.github.rivomesh.gaussdb.jdbc.Driver;

public final class OpenGaussRestrictedQueryProvider extends GaussRestrictedQueryProvider {
    @Override public String product() { return "OPENGAUSS"; }
    @Override protected Driver driver() { return new Driver(); }
}
