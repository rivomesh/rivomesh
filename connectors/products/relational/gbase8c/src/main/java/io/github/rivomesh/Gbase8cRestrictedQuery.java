package io.github.rivomesh;

import io.github.rivomesh.cdc.Gbase8cProfile;

public final class Gbase8cRestrictedQuery extends PgCompatibleRestrictedQuery {
    public Gbase8cRestrictedQuery() {
        super(Gbase8cSourceProvider.PRODUCT, Gbase8cSourceProvider.PREFIX, Gbase8cSourceProvider.DRIVER,
                5432, Gbase8cProfile::observe, "c.parttype='n' AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)");
    }
}
