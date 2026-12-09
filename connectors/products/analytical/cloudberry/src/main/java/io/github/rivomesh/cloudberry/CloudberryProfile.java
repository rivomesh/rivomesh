package io.github.rivomesh.cloudberry;

import io.github.rivomesh.api.JdbcAnalyticalProfile.PostgresMpp;

public final class CloudberryProfile implements PostgresMpp {
    @Override public String product() { return "CLOUDBERRY"; }
    @Override public String versionSignature() { return "cloudberry"; }
    @Override public String qualifiedWriterVersion() { return "2.2.0"; }
    @Override public String heapWriterSetting() { return "SET default_table_access_method='heap'"; }
    @Override public String ordinaryRelationFilter() { return "NOT c.relispartition"; }
}
