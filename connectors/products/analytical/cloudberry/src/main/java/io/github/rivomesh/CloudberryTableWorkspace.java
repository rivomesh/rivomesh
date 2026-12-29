package io.github.rivomesh;

import io.github.rivomesh.cloudberry.CloudberryProfile;

public final class CloudberryTableWorkspace {
    private CloudberryTableWorkspace() {}
    private static final CloudberryProfile ENGINE=new CloudberryProfile();
    private static final JdbcTableWorkspace.Profile PROFILE=MppTableWorkspace.profile(ENGINE);

    public static final class Reader extends JdbcTableWorkspace.Reader {
        public Reader() {super(PROFILE);}
    }
    public static final class Lineage extends JdbcTableWorkspace.Lineage {
        public Lineage() {super(PROFILE);}
    }
    public static final class Plan extends JdbcTableWorkspace.Plan {
        public Plan() {super(PROFILE);}
    }
    public static final class Writer extends MppTableWorkspace.Writer {
        public Writer() {super(ENGINE);}
    }
}
