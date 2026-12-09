package io.github.rivomesh.greenplum;

import io.github.rivomesh.api.JdbcAnalyticalProfile.PostgresMpp;

public final class GreenplumProfile implements PostgresMpp {
    @Override public String product() { return "GREENPLUM"; }
    @Override public String versionSignature() { return "greenplum"; }
    @Override public String qualifiedWriterVersion() { return "6.25.3"; }
    @Override public String heapWriterSetting() { return "SET gp_default_storage_options='appendonly=false'"; }
    @Override public String ordinaryRelationFilter() { return "NOT EXISTS (SELECT 1 FROM pg_catalog.pg_exttable e WHERE e.reloid = c.oid)"; }

    @Override public boolean matchesVersion(String version) {
        return PostgresMpp.super.matchesVersion(version) && !version.contains("cloudberry");
    }

    @Override public String journalDdl(String sql) {
        return sql.replaceFirst("^CREATE INDEX IF NOT EXISTS ", "CREATE INDEX ");
    }
}
