package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public final class OracleSourceProvider implements DatabaseSourceProvider.Configured<OracleSourceProvider.Settings> {
    static final String PRODUCT = "ORACLE";
    public record Endpoint(String url, String username, String password) {
        @Override public String toString() { return "Oracle endpoint"; }
    }

    public static final class Settings {
        NativeSettings source;
        String database;
        Endpoint root, pdb;
        List<String> tables;
        boolean allowVirtualNumericColumns;
        long archivePollMillis;
        String archiveDictionaryStartScn, startCut, startScn;
    }

    @Override public String product() { return PRODUCT; }
    @Override public Class<Settings> settingsType() { return Settings.class; }
    @Override public FileProbe fileProbe() { return new FileProbe("probe-oracle", OracleSourceProbe::inspect); }
    @Override public JournalEvidence journalEvidence() { return new JournalEvidence(true, false); }

    private static final FailureEvidence<OracleDdlEvidence> DDL = new FailureEvidence<>("ORACLE_REDO_DDL_REQUIRES_PLAN",
            "oracle_ddl_failure", "blockedArchiveEvent", "ORACLE_DDL_EVIDENCE", OracleDdlEvidence.class, 2048,
            "dictionaryMode", "ONLINE_CATALOG", OracleDdlEvidence::binds, OracleArchiveRead::failedDdl);

    @Override public io.github.rivomesh.api.SourceRecoveryApprovalProvider recoveryApproval() {
        return new io.github.rivomesh.oracle.OracleColumnApproval();
    }

    @Override public RecoveryCatalog recoveryCatalog() {
        return new RecoveryCatalog("CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL", null,
                List.of(), java.util.Set.of(DDL.failureCode()));
    }

    @Override public List<FailureEvidence<?>> failureEvidence() { return List.of(DDL); }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        var settings = new Settings();
        settings.source = source;
        settings.database = database;
        settings.root = endpoint(options.path("root"));
        settings.pdb = endpoint(options.path("pdb"));
        settings.tables = new ArrayList<>();
        options.path("tables").forEach(table -> settings.tables.add(table.textValue()));
        settings.allowVirtualNumericColumns = options.path("allowVirtualNumericColumns").asBoolean();
        settings.archivePollMillis = options.path("archivePollMillis").asLong();
        settings.archiveDictionaryStartScn = options.path("archiveDictionaryStartScn").textValue();
        settings.startCut = options.path("startCut").textValue();
        settings.startScn = options.path("startScn").textValue();
        return settings;
    }

    private static Endpoint endpoint(JsonNode value) {
        return value.isObject() ? new Endpoint(value.path("url").textValue(), value.path("username").textValue(),
                value.path("password").textValue()) : null;
    }

    private static boolean endpoint(Endpoint value) {
        return OracleJdbcAddress.isValid(value.url) && value.username != null && !value.username.trim().isEmpty();
    }

    static Connection connect(Endpoint value, Context context) throws Exception {
        String endpoint = context.resolveVariables().apply(value.url);
        String user = context.resolveVariables().apply(value.username);
        if (!OracleJdbcAddress.isValid(endpoint)) throw new IllegalArgumentException("ORACLE_THIN_SERVICE_URL_REQUIRED");
        if (user == null || user.trim().isEmpty()) throw new IllegalArgumentException("ORACLE_USER_REQUIRED");
        return context.jdbc().open(new OracleJdbcSession().driver(), OracleTcpsAddress.withRequiredIdentity(endpoint),
                user, context.resolveVariables().apply(value.password), Map.of());
    }

    @Override public String validate(Settings options, int maximumRows) {
        var source = options.source;
        if(options.root==null||options.pdb==null||!endpoint(options.root)||!endpoint(options.pdb)
                ||options.database==null||!options.database.matches("[A-Z][A-Z0-9_]{0,127}")
                ||source.clusterId()==null||!source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                ||options.archivePollMillis<250||options.archivePollMillis>30000||maximumRows<1)
            throw new IllegalArgumentException("ORACLE_SOURCE_CONFIG_INVALID");
        if(!source.noPeerNodes()||!Arrays.asList("AUTO","SINGLE").contains(source.topology()))
            throw new IllegalArgumentException("ORACLE_SINGLE_PRIMARY_REQUIRED");
        if(!OracleSourceVersions.validExpectation(source.expectedVersion()))
            throw new IllegalArgumentException("SOURCE_VERSION_PROFILE_INVALID");
        if(options.archiveDictionaryStartScn!=null&&!options.archiveDictionaryStartScn.matches("[1-9][0-9]{0,19}"))
            throw new IllegalArgumentException("ORACLE_ARCHIVE_DICTIONARY_SCN_INVALID");
        if(options.startScn!=null&&(options.startCut==null||!options.startScn.matches("[1-9][0-9]{0,19}")))
            throw new IllegalArgumentException("ORACLE_HISTORICAL_CUT_INVALID");
        if(options.startCut!=null){
            var cut=OracleCdcSource.decodeCut(options.startCut);
            if(!source.clusterId().equals(cut.position().getSourceId()))
                throw new IllegalArgumentException("ORACLE_POSITION_IDENTITY_MISMATCH");
        }
        Set<String> owners=new TreeSet<>();
        for(String table:OracleSourceProbe.selectedTables(options.tables))owners.add(table.substring(0,table.indexOf('.')));
        if(!owners.equals(new TreeSet<>(source.databases())))throw new IllegalArgumentException("ORACLE_SOURCE_SCOPE_MISMATCH");
        return null;
    }

    @Override public Connection openInspection(Settings settings, Context context) throws Exception {
        return connect(settings.pdb, context);
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws Exception {
        validate(settings, context.maximumRows());
        return new OracleCdcSource(settings, context);
    }
}
