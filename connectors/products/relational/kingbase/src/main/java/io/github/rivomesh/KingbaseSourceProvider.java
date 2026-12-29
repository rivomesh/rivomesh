package io.github.rivomesh;

import io.github.rivomesh.cdc.KingbaseProfile;

public final class KingbaseSourceProvider extends PgCompatibleSnapshotProvider {
    @Override protected PgSlotProtocol protocol(){return new KingbaseDecoderbufs();}
    static final String PRODUCT = "KINGBASE";
    static final String DRIVER = "com.kingbase8.Driver";
    static final String PREFIX = "jdbc:kingbase8://";

    public KingbaseSourceProvider() {
        super(PRODUCT, DRIVER, PREFIX, "NOT c.relispartition", "a.attgenerated", KingbaseProfile::check);
    }
}
