import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.example.clickhouse.AtomicClickHouseProvider;
import java.util.Map;

/** The real ClickHouse profile with an unsupported declared SPI version. */
public final class IncompatibleAnalyticalProvider implements AnalyticalTargetProvider {
    @Override public int spiVersion() { return Integer.MAX_VALUE; }
    @Override public Profile profile() { return new AtomicClickHouseProvider().profile(); }
    @Override public void validateLogin(Login login) { throw disabled(); }
    @Override public void validateOptions(Map<String,String> options) { throw disabled(); }
    @Override public String columnType(TableSchema.Column column) { throw disabled(); }
    @Override public JsonNode indexPlan(TableSchema table, Settings settings) { throw disabled(); }
    @Override public Map<String,Object> probe(Settings settings) { throw disabled(); }
    @Override public ConfirmedPublisher open(Settings settings) { throw disabled(); }

    private static AssertionError disabled() { return new AssertionError("Incompatible provider was executed"); }
}
