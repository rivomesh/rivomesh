import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Read-only comparison of the records that a resumed message task must preserve. */
class MessageConnectorReceipts {
    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[0]));
        var settings = config.existingJournalSettings();
        String schema = "\"" + settings.namespace + "\".";
        try (var db = JdbcConnections.open(settings.driver,settings.url,settings.username,settings.password)) {
            var evidence = new LinkedHashMap<String,Object>();
            evidence.put("configurationFingerprint",config.fingerprint());
            evidence.put("job",query(db,schema,"job","fingerprint,generation,captured","",config.pipelineId));
            evidence.put("transport",query(db,schema,"publication_transport","generation,payload","",config.pipelineId));
            evidence.put("receipt",query(db,schema,"publication","stream_seq,transaction_id,transaction_hash","",config.pipelineId));
            evidence.put("identity",query(db,schema,"publication_schema","payload_hash"," AND table_id='_transport'",config.pipelineId));
            System.out.println(Codec.encode(evidence));
        }
    }

    private static Map<String,Object> query(java.sql.Connection db, String schema, String table, String columns,
                                            String predicate, String pipeline) throws Exception {
        try (var query = db.prepareStatement("SELECT "+columns+" FROM "+schema+"\"rm_"+table+"\" WHERE pipeline_id=?"+predicate)) {
            query.setString(1,pipeline);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing "+table+" evidence");
                var result = new LinkedHashMap<String,Object>();
                var metadata = row.getMetaData();
                for (int i = 1; i <= metadata.getColumnCount(); i++) result.put(metadata.getColumnLabel(i).toLowerCase(java.util.Locale.ROOT),row.getString(i));
                if (row.next()) throw new IllegalStateException("Unexpected second "+table+" record");
                return result;
            }
        }
    }
}
