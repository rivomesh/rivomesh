package io.github.rivomesh;

import io.github.rivomesh.cdc.Gbase8cProfile;

public final class Gbase8cSourceProvider extends PgCompatibleSnapshotProvider {
    @Override protected PgSlotProtocol protocol(){return new Gbase8cMppDb();}
    static final String PRODUCT = "GBASE_8C";
    static final String DRIVER = "com.gbase8c.Driver";
    static final String PREFIX = "jdbc:gbase8c://";

    public Gbase8cSourceProvider() {
        super(PRODUCT, DRIVER, PREFIX, "c.parttype='n' AND NOT COALESCE('orientation=column'=ANY(c.reloptions),false)",
                "d.adgencol", Gbase8cProfile::check);
    }
}
