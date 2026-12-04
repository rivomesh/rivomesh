package io.github.rivomesh;

import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.CatalogSnapshotAdapter;
import io.github.rivomesh.cdc.ClickHouseHttpClient;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.ArrayList;
import java.util.List;

public final class ClickHouseSourceProvider implements CatalogSnapshotProvider {
    private static final String PRODUCT = "CLICKHOUSE";

    @Override
    public String product() {
        return PRODUCT;
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new Source(settings);
    }

    private static final class Source extends CatalogSnapshotAdapter {
        private final ClickHouseSnapshotRows rows;

        Source(SourceSettings settings) throws Exception {
            super(PRODUCT, settings);
            var http = new ClickHouseHttpClient.Settings();
            http.url = settings.login().endpoint();
            http.username = settings.login().username();
            http.password = settings.login().credential() == null ? "" : settings.login().credential();
            rows = new ClickHouseSnapshotRows(http, settings.clusterId());
            try {
                baseline = position();
            } catch (Exception failure) {
                rows.close();
                throw failure;
            }
        }

        @Override
        protected String identity() throws Exception {
            return rows.identity();
        }

        @Override
        public List<TableSchema> discover() throws Exception {
            var tables = new ArrayList<TableSchema>();
            for (String namespace : settings.namespaces())
                tables.addAll(rows.tables(namespace, settings.sourceTables().getOrDefault(namespace, List.of())));
            return List.copyOf(tables);
        }

        @Override
        public Snapshot snapshot(TableSchema table) throws Exception {
            return rows.snapshot(table, baseline);
        }

        @Override
        public void requireSeparateDatabase(String driver, String url, String username, String password) {
            // ClickHouse source reads use HTTP and never share a JDBC journal session.
        }

        @Override
        public void close() {
            rows.close();
        }
    }
}
