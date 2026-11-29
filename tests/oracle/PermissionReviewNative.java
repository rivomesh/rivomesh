import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineEngine;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.FlowPermissionReview;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;

/** Runs the real Oracle catalog review separately from any CDC execution. */
public class PermissionReviewNative {
    public static void main(String[] args) throws Exception {
        if (args[0].equals("preview")) {
            var config = PipelineConfig.load(Path.of(args[1]));
            System.out.println(Codec.encode(PipelineEngine.previewProjection(config)));
            return;
        }
        try (var connection = DriverManager.getConnection(args[1], args[2], System.getenv("RIVOMESH_ORACLE_REVIEW_PASSWORD"))) {
            if (args[0].equals("target-linguistic")) {
                try (var session = connection.createStatement()) {
                    session.execute("ALTER SESSION SET NLS_COMP=LINGUISTIC");
                    session.execute("ALTER SESSION SET NLS_SORT=BINARY_CI");
                }
            }
            var review = new FlowPermissionReview();
            if (args[0].equals("source")) {
                review.oracleSource(connection, List.of("RM_REVIEW_SOURCE.ORDERS"));
            } else {
                var table = new TableSchema();
                table.database = "RM_REVIEW_SOURCE";
                table.name = "ORDERS";
                for (String name : List.of("ID", "NOTE")) {
                    var column = new TableSchema.Column();
                    column.name = name;
                    table.columns.add(column);
                }
                var target = new PipelineConfig.Target();
                target.id = "oracle";
                target.product = TargetProduct.ORACLE;
                target.metadataSchema = "RM_REVIEW_RECEIPTS";
                target.mappings = Map.of("RM_REVIEW_SOURCE", "RM_REVIEW_TARGET");
                target.tableRoutes = List.of(Codec.decode("""
                        {"sourceDatabase":"RM_REVIEW_SOURCE","sourceTable":"ORDERS",
                         "targetNamespace":"RM_REVIEW_TARGET","targetTable":"orders_projection"}
                        """, io.github.rivomesh.cdc.TableRouting.Rule.class));
                review.oracleDestination(connection, target, List.of(table));
            }
            System.out.println(Codec.encode(review.view()));
        }
    }
}
