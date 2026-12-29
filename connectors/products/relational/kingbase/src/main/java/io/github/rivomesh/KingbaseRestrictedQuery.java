package io.github.rivomesh;

import io.github.rivomesh.cdc.KingbaseProfile;

public final class KingbaseRestrictedQuery extends PgCompatibleRestrictedQuery {
    public KingbaseRestrictedQuery() {
        super(KingbaseSourceProvider.PRODUCT, KingbaseSourceProvider.PREFIX, KingbaseSourceProvider.DRIVER,
                54321, KingbaseProfile::observe, "NOT c.relispartition AND NOT c.relrowsecurity");
    }
}
