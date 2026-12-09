package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;
import java.util.Map;

/** Read-only proof from the source's retained archive for an already recorded failure. */
public interface ArchivedSourceRecovery {
    record ColumnChange(TableSchema before, TableSchema after, SourcePosition position,
                        String column, int precision, int scale, String nativeType) {}

    Map<String, Object> reviewArchivedFailure(SourcePosition checkpoint, List<TableSchema> history,
                                               JsonNode event) throws Exception;

    ColumnChange reviewArchivedColumn(SourcePosition checkpoint, List<TableSchema> history,
                                     JsonNode event) throws Exception;
}
