package io.github.rivomesh;

import java.net.URI;

/** Operator-pinned alternate for an existing centralized slot. No addresses from SQL or task input. */
record GaussPrimaryRoute(String url, String system, String timeline, String oid) {
    static final String ENV="RIVOMESH_GAUSSDB_CDC_PRIMARY_ROUTES";

    static GaussPrimaryRoute find(String rules,String pipeline,String slot,String original) {
        if(rules==null || rules.isBlank()) return null;
        GaussPrimaryRoute found=null;
        for(String rule:rules.split(";",-1)) {
            String[] parts=rule.split("[|]",-1);
            if(!pipeline.equals(parts[0])) continue;
            if(parts.length!=7 || !slot.equals(parts[1]) || found!=null
                    || !parts[3].matches("[0-9]+") || !parts[4].matches("[0-9]+") || !parts[5].matches("[0-9]+"))
                throw invalid();
            String prefix="jdbc:postgresql://";
            if(!original.startsWith(prefix) || !original.substring(prefix.length()).equals(parts[2])
                    || !parts[2].matches("[a-zA-Z0-9.-]+:[0-9]+/[a-zA-Z0-9_-]+")
                    || !parts[6].matches("[a-zA-Z0-9.-]+:[0-9]+")) throw invalid();
            URI primary=URI.create("postgresql://"+parts[6]);
            if(primary.getHost()==null || primary.getPort()<1 || primary.getPort()>65535) throw invalid();
            found=new GaussPrimaryRoute(prefix+parts[6]+parts[2].substring(parts[2].indexOf('/')),parts[3],parts[4],parts[5]);
        }
        return found;
    }
    void verify(GaussDbSnapshotSource.Identity actual) {
        if(!system.equals(actual.system()) || !timeline.equals(actual.timeline()) || !oid.equals(actual.databaseOid()))
            throw new IllegalStateException("GAUSSDB_CDC_IDENTITY_CHANGED");
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("GAUSSDB_CDC_PRIMARY_ROUTE_INVALID");}
}
