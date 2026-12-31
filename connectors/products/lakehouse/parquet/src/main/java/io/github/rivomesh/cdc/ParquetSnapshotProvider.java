package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider.ConsoleHints;
import io.github.rivomesh.api.NativeSnapshotProvider.LocalizedText;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.TaskScope;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Mounted Apache Parquet document snapshots and typed relational exports. */
public final class ParquetSnapshotProvider implements SnapshotFileProvider, SnapshotFileProvider.Inspector {
    private static final int WORKSPACE_CELL_LIMIT = 8_192;

    @Override public Profile profile() {
        return new Profile(ParquetSnapshotSource.TYPE, "Apache Parquet", "PARQUET_DOCS_V1",
                ParquetSnapshotSource.SCOPE, "RIVOMESH_PARQUET_ROOT", "parquet://local/documents",
                "META-INF/rivomesh/parquet/logo.png");
    }

    @Override public boolean verified(Role role) { return true; }

    @Override public CatalogEvidence catalogEvidence(Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(
                    "DuckDB 1.5.6 reads mounted document Parquet files into PostgreSQL 17.12. Verified original IDs and JSON, single-file SELECT and restart with both journals.",
                    "已用 DuckDB 1.5.6 验证挂载目录中的文档 Parquet 全量至 PostgreSQL 17.12，保留原 ID 和 JSON，支持单文件 SELECT 及两种日志重启恢复。",
                    List.of(evidence("MOUNTED_DOCUMENT_FILES_TO_POSTGRESQL")));
            case SINK -> new CatalogEvidence(
                    "PostgreSQL 17.12 document and keyed relational tables to mounted Parquet files. The full-load profile preserves supported column types and nulls, with atomic publication and recovery using either journal.",
                    "PostgreSQL 17.12 文档表和带主键的关系表可全量写入挂载目录中的 Parquet 文件，保留支持的列类型和空值。支持完整文件原子发布、原生回读及两种日志恢复。",
                    List.of(evidence("POSTGRESQL_DOCUMENT_TABLE_TO_MOUNTED_FILES")));
        };
    }

    private static ConnectorCapability.Profile evidence(String topology) {
        return new ConnectorCapability.Profile("DuckDB 1.5.6", topology, List.of(ConnectorCapability.Mode.SNAPSHOT));
    }

    @Override public ConsoleHints consoleHints() {
        var labels = Map.ofEntries(
                Map.entry("sourceEndpoint", new LocalizedText("挂载数据集地址", "Mounted dataset address")),
                Map.entry("endpointHelp", new LocalizedText("使用 parquet://local/目录名。目录位于执行节点的 RIVOMESH_PARQUET_ROOT 下，默认 data/parquet。无需账号或凭据。", "Use parquet://local/directory. The directory is under the executor’s RIVOMESH_PARQUET_ROOT, default data/parquet. Leave credentials blank.")),
                Map.entry("sourceSelection", new LocalizedText("源文件范围", "Source file scope")),
                Map.entry("sourceRequirements", new LocalizedText("从挂载目录选择不可变的文档 Parquet 文件。文件须包含 record_id 与 document 两列，document 为 JSON 对象文本。", "Select immutable document Parquet files. Each file has record_id and document columns. The document column holds JSON object text.")),
                Map.entry("targetMapping", new LocalizedText("文件名前缀", "Filename prefix")),
                Map.entry("targetHelp", new LocalizedText("选择有主键的 PostgreSQL 表。支持文档表和常见关系表列类型，全量完成后原子发布为 前缀__表名.parquet。", "Select PostgreSQL tables with a primary key. The full load supports document tables and common relational types, and atomically publishes prefix__table.parquet.")),
                Map.entry("workspaceHelp", new LocalizedText(
                        "使用 files 列出挂载文件，或执行 SELECT record_id, \"document\" FROM 文件名。FROM 中省略 .parquet 扩展名。",
                        "Use files to list mounted files, or SELECT record_id, \"document\" FROM filename without the .parquet extension.")));
        var errors = Map.ofEntries(
                Map.entry("PARQUET_DATASET_NOT_VISIBLE", new LocalizedText("执行节点看不到这个数据集目录。请核对挂载根和目录名称。", "The executor cannot see this dataset directory. Check the mounted root and directory name.")),
                Map.entry("PARQUET_TARGET_PREFIX_REQUIRED", new LocalizedText("请选择一个源 Schema，并填写小写字母开头、只包含小写字母和数字的文件名前缀。", "Select one schema and an alphanumeric lowercase filename prefix starting with a letter.")),
                Map.entry("PARQUET_TARGET_PRIMARY_KEY_REQUIRED", new LocalizedText("请选择有主键的源表。", "Select a source table with a primary key.")),
                Map.entry("PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED", new LocalizedText("此列无法导出为当前 Parquet 档案。请查看预检的列信息与支持的类型。", "The column cannot be exported by this Parquet profile. Check the column in preflight and review the supported types.")),
                Map.entry("PARQUET_TARGET_TABLE_NAME_INVALID", new LocalizedText("表名须以小写字母开头，最多 31 位，可包含数字与下划线。", "Use a table name up to 31 characters, starting with a lowercase letter and allowing digits and underscores.")),
                Map.entry("PARQUET_TARGET_COLUMN_NAME_CONFLICT", new LocalizedText("列名忽略大小写后重复。请调整同步范围或源表的列名。", "Column names collide when compared without case. Adjust the source columns or sync scope.")),
                Map.entry("PARQUET_TARGET_COLUMN_LIMIT", new LocalizedText("当前 Parquet 档案每张表最多支持 256 列。", "This Parquet profile supports up to 256 columns per table.")),
                Map.entry("PARQUET_DOCUMENT_SCHEMA_REQUIRED", new LocalizedText("文件须包含两列 UTF8 字符串，record_id 和 document。document 保存 JSON 对象。", "Use two UTF8 columns, record_id and document. The document column holds JSON object text.")),
                Map.entry("PARQUET_WORKSPACE_INDEX_REQUIRED", new LocalizedText("请在 FROM 指定一个已挂载的 Parquet 文件名，省略 .parquet 扩展名。", "Use one mounted filename without the .parquet extension in FROM.")),
                Map.entry("PARQUET_WORKSPACE_SELECT_REQUIRED", new LocalizedText("请输入一条针对单个文件的只读 SELECT。", "Enter one read-only SELECT against a single file.")),
                Map.entry("PARQUET_TARGET_FILE_EXISTS", new LocalizedText("目标文件已存在。请选择新的文件名前缀。", "The target file already exists. Choose a separate filename prefix.")));
        return new ConsoleHints(profile().endpointExample(), List.of("parquet://local/"), true,
                "[a-z][a-z0-9_]{0,30}", "PARQUET_TARGET_PREFIX_REQUIRED", "{ \"operation\": \"files\" }", labels, errors);
    }

    @Override public void validateConnection(String endpoint) { ParquetFiles.dataset(endpoint); }

    @Override public void validateSource(SourceSettings settings) {
        validateConnection(settings.endpoint());
        if (settings.files().stream().anyMatch(file -> !ParquetFiles.identifier(file)))
            throw new IllegalArgumentException("PARQUET_SOURCE_SELECT_FILES");
    }

    @Override public boolean supportsMergedSnapshot() { return true; }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1
                || !ParquetSnapshotSink.prefix(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("PARQUET_TARGET_PREFIX_REQUIRED");
    }

    @Override public void validateLegacySourceTask(TaskScope.Source scope) {
        if (scope.targets().stream().map(TaskScope.Target::product).distinct().count()>1 || !scope.snapshotOnly() || scope.targets().stream().anyMatch(target ->
                !java.util.Set.of("POSTGRESQL","PARQUET").contains(target.product()) || target.reuseBusinessStructure()))
            throw new IllegalArgumentException("PARQUET_SOURCE_POSTGRESQL_FULL_REQUIRED");
    }

    @Override public void validateLegacyTargetTask(TaskScope.Target scope) {
        if (!java.util.Set.of("POSTGRESQL","PARQUET").contains(scope.sourceProduct()) || scope.mode() != TaskScope.Mode.SNAPSHOT_ONLY
                || !scope.downgradeBusinessUnique() || scope.reuseBusinessStructure() || scope.hasCustomRoutes()
                || scope.managedJournal())
            throw new IllegalArgumentException("PARQUET_TARGET_SNAPSHOT_ONLY");
    }

    @Override public String probe(String endpoint, Role role) throws Exception {
        var root = ParquetFiles.directory(endpoint);
        if (role == Role.SINK && !Files.isWritable(root))
            throw new IllegalStateException("PARQUET_DATASET_NOT_WRITABLE");
        try (var engine = ParquetFiles.engine()) { return "Apache Parquet"; }
    }

    @Override public List<String> list(String endpoint) throws Exception {
        return ParquetFiles.files(ParquetFiles.directory(endpoint));
    }

    @Override public boolean supportsScopedSelect() { return true; }

    @Override public boolean selectableFile(String file) { return ParquetFiles.fileIdentifier(file); }

    @Override public Description describe(String endpoint, String name) throws Exception {
        var file = ParquetFiles.file(ParquetFiles.directory(endpoint),name);
        String version = ParquetFiles.digest(file);
        long bytes = Files.size(file);
        var fields = new ArrayList<Field>();
        try (var engine = ParquetFiles.engine(); var statement = engine.createStatement()) {
            String path = ParquetFiles.literal(file);
            try (var columns = statement.executeQuery("DESCRIBE SELECT * FROM read_parquet("+path+")")) {
                while (columns.next()) {
                    if (fields.size()>=256) throw new IllegalArgumentException("PARQUET_WORKSPACE_COLUMN_LIMIT");
                    fields.add(new Field(columns.getString(1), columns.getString(2)));
                }
            }
            try (var metadata = statement.executeQuery("SELECT num_row_groups FROM parquet_file_metadata("+path+")")) {
                if (!metadata.next()) throw new IllegalStateException("PARQUET_FILE_NOT_VISIBLE");
                long groups = metadata.getLong(1);
                if (metadata.next() || !version.equals(ParquetFiles.digest(file)))
                    throw new IllegalStateException("PARQUET_FILE_CHANGED");
                return new Description(version,bytes,groups,fields);
            }
        }
    }

    @Override public Preview preview(String endpoint, String name, int maxRows) throws Exception {
        if (!selectableFile(name)) throw new IllegalArgumentException("PARQUET_WORKSPACE_INDEX_REQUIRED");
        return select(endpoint, name, "SELECT * FROM \"" + name + "\" LIMIT " + maxRows, maxRows);
    }

    @Override public Preview select(String endpoint, String name, String boundedStatement, int maxRows) throws Exception {
        var file = ParquetFiles.file(ParquetFiles.directory(endpoint), name);
        ParquetFiles.checkFileSize(file);
        try (var engine = ParquetFiles.engine(); var statement = engine.createStatement()) {
            statement.execute("CREATE TEMP TABLE \"" + name + "\" AS SELECT * FROM read_parquet("
                    + ParquetFiles.literal(file) + ")");
            statement.execute("SET enable_external_access=false");
            try (var query = statement.executeQuery(boundedStatement)) {
                var columns = new ArrayList<String>();
                var metadata = query.getMetaData();
                for (int index = 1; index <= metadata.getColumnCount(); index++)
                    columns.add(metadata.getColumnLabel(index));
                var rows = new ArrayList<List<String>>();
                while (rows.size() < maxRows && query.next()) {
                    var row = new ArrayList<String>();
                    for (int index = 1; index <= columns.size(); index++) {
                        String value = query.getString(index);
                        row.add(value == null || value.length() <= WORKSPACE_CELL_LIMIT
                                ? value : value.substring(0, WORKSPACE_CELL_LIMIT));
                    }
                    rows.add(Collections.unmodifiableList(row));
                }
                return new Preview(List.copyOf(columns), List.copyOf(rows));
            }
        }
    }

    @Override public String sourceObjectKind() { return "PARQUET FILE"; }

    @Override public ProjectionKind projectionKind(TableSchema table) {
        return ParquetSnapshotSink.documentTable(table) ? ProjectionKind.DOCUMENT_COLUMNS : ProjectionKind.RELATIONAL_COLUMNS;
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return ParquetSnapshotSink.filename(settings.mappings().values().iterator().next(), table);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) { ParquetSnapshotSink.validateTable(table); }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new ParquetSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new ParquetSnapshotSink(settings, store);
    }
}
