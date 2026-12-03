import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;

/** Reads the original, retained journal without running a migration or a Worker. */
class AnalyticalRollingEvidence {
    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[0]));
        var settings = config.existingJournalSettings();
        try (var db = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password)) {
            String schema = "\"" + settings.namespace + "\".\"rm_";
            Map<String,Object> evidence = new LinkedHashMap<>();
            evidence.put("fingerprint", config.fingerprint());
            evidence.put("job", one(db, schema, config.pipelineId, "job", "fingerprint,generation,epoch,captured"));
            evidence.put("receipt", one(db, schema, config.pipelineId, "publication",
                    "stream_seq,transaction_id,transaction_hash"));
            evidence.put("transport", one(db, schema, config.pipelineId, "publication_transport", "generation,payload"));
            var snapshots = new TreeSet<String>();
            try (var query = db.prepareStatement("SELECT snapshot_id FROM " + schema + "snapshot\" WHERE pipeline_id=?")) {
                query.setString(1, config.pipelineId);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) snapshots.add(rows.getString(1));
                }
            }
            evidence.put("snapshots", snapshots);
            System.out.println(Codec.encode(evidence));
        }
    }

    private static Map<String,String> one(Connection db, String schema, String pipeline,
                                           String table, String columns) throws Exception {
        try (var query = db.prepareStatement("SELECT " + columns + " FROM " + schema + table + "\" WHERE pipeline_id=?")) {
            query.setString(1, pipeline);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No retained " + table);
                var result = new LinkedHashMap<String,String>();
                for (int i = 1; i <= row.getMetaData().getColumnCount(); i++)
                    result.put(row.getMetaData().getColumnLabel(i).toLowerCase(java.util.Locale.ROOT), row.getString(i));
                if (row.next()) throw new IllegalStateException("Unexpected second " + table + " record");
                return result;
            }
        }
    }
}
