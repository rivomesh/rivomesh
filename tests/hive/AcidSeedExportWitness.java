import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

import org.apache.hadoop.hive.common.ValidTxnList;
import org.apache.hadoop.hive.common.ValidTxnWriteIdList;
import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.ql.hooks.ExecuteWithHookContext;
import org.apache.hadoop.hive.ql.hooks.HookContext;
import org.apache.hadoop.hive.ql.hooks.ReadEntity;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.Table;

/** Test-only HiveServer2 execution hook. Observe the snapshot of the export statement itself. */
public final class AcidSeedExportWitness implements ExecuteWithHookContext {
    @Override
    public void run(HookContext context) throws Exception {
        if (context.getHookType() != HookContext.HookType.POST_EXEC_HOOK) return;
        String sql = context.getQueryPlan().getQueryStr();
        if (sql == null || !sql.startsWith("INSERT OVERWRITE DIRECTORY 'hdfs://127.0.0.1:9000/rivomesh/seed/rows'")) return;
        if (!context.isHiveServerQuery() || context.getOperationId() == null)
            throw new IllegalStateException("Export must use the disposable HiveServer2 fixture");
        Table table = context.getInputs().stream().filter(input -> input.getType() == ReadEntity.Type.TABLE)
                .map(ReadEntity::getTable).filter(source -> source.getDbName().equals("seed_model")
                        && source.getTableName().equals("accounts")).findFirst().orElseThrow(
                                () -> new IllegalStateException("ACID input relation unavailable"));
        String validTxns = context.getConf().get(ValidTxnList.VALID_TXNS_KEY);
        String encoded = context.getConf().get(ValidTxnWriteIdList.VALID_TABLES_WRITEIDS_KEY);
        if (validTxns == null || encoded == null) throw new IllegalStateException("Export query write IDs unavailable");
        ValidWriteIdList writes = new ValidTxnWriteIdList(encoded).getTableValidWriteIdList("seed_model.accounts");
        if (writes == null || !table.getTTable().isSetId() || writes.getHighWatermark() < 3)
            throw new IllegalStateException("Missing native table ID or ACID write IDs");
        String catalog = table.getTTable().getCatName();
        String storeId = Hive.get().getMSC().getMetastoreDbUuid();
        if (catalog == null || storeId == null) throw new IllegalStateException("Missing HMS identity");
        String name = "observed-" + java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString(context.getOperationId().getBytes(StandardCharsets.UTF_8)) + ".txt";
        Files.write(Paths.get("/fixture-run", name), Arrays.asList("hms=" + storeId, "catalog=" + catalog,
                "tableId=" + table.getTTable().getId(), "database=" + table.getDbName(),
                "table=" + table.getTableName(), "location=" + table.getDataLocation(),
                "operationId=" + context.getOperationId(), "queryId=" + context.getQueryPlan().getQueryId(),
                "validTxns=" + validTxns, "validWriteIds=" + writes.writeToString(),
                "highWatermark=" + writes.getHighWatermark()), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }

}
